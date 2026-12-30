/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.compute.lucene.query.LuceneQueryEvaluator;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperator;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.rest.action.admin.cluster.RestNodesCapabilitiesAction;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceStatsFilteredOrNullAggWithEval;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plugin.EsqlFeatures;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;

import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * A {@link Set} of "capabilities" supported by the {@link RestEsqlQueryAction}
 * and {@link RestEsqlAsyncQueryAction} APIs. These are exposed over the
 * {@link RestNodesCapabilitiesAction} and we use them to enable tests.
 *
 * <p>There are two ways to declare an ES|QL capability:
 * <ol>
 *   <li><strong>Global ({@link Cap} enum, this file)</strong>: use when a capability applies
 *       across ES|QL generally, or when it touches many functions at once.</li>
 *   <li><strong>Per-function ({@link FunctionDefinition.Builder#capabilities})</strong>:
 *       use when a capability is specific to one function or a small number of functions.
 *       These are auto-registered with the prefix {@code fn_<funcname>_<sub>}.</li>
 * </ol>
 */
public class EsqlCapabilities {
    /**
     * ESQL capabilities.
     *
     * @param all if {@code false} then only <strong>enabled</strong> capabilities are returned,
     *            otherwise <strong>all</strong> known capabilities are returned.
     */
    public static EsqlCapabilities capabilities(EsqlFunctionRegistry functions, boolean all) {
        Builder builder = new Builder(all);
        for (Cap cap : Cap.values()) {
            builder.add(cap.capabilityName(), cap.isEnabled());
        }

        /*
         * Add all of our cluster features without the leading "esql."
         */
        for (NodeFeature feature : new EsqlFeatures().getFeatures()) {
            builder.add(cap(feature), true);
        }

        if (all) {
            functions = functions.snapshotRegistry();
        }
        functions.addCapabilities(builder);
        return builder.build();
    }

    public static class Builder {
        private final Set<String> capabilities = new HashSet<>();
        private final boolean all;

        public Builder(boolean all) {
            this.all = all;
        }

        public boolean all() {
            return all;
        }

        public void add(String cap, boolean enabled) {
            if (all || enabled) {
                boolean firstTime = capabilities.add(cap);
                if (firstTime == false) {
                    throw new IllegalStateException("duplicate capability [" + cap + "]");
                }
            }
        }

        public EsqlCapabilities build() {
            return new EsqlCapabilities(Set.copyOf(capabilities));
        }
    }

    /**
     * Global ES|QL capabilities. Use this for capabilities that apply across ES|QL generally,
     * or that touch many functions at once. For capabilities specific to one function or a small
     * number of functions, use {@link FunctionDefinition.Builder#capabilities}
     * instead.
     */
    public enum Cap {
        /**
         * Introduction of {@code MV_SORT}, {@code MV_SLICE}, and {@code MV_ZIP}.
         * Added in #106095.
         */
        MV_SORT,

        /**
         * When we disabled some broken optimizations around {@code nullable}.
         * Fixed in #105691.
         */
        DISABLE_NULLABLE_OPTS,

        /**
         * Introduction of {@code ST_X} and {@code ST_Y}. Added in #105768.
         */
        ST_X_Y,

        /**
         * Quantize results of {@code ST_X} and {@code ST_Y} and related functions
         */
        ST_X_Y_QUANTIZED,

        /**
         * Changed precision of {@code geo_point} and {@code cartesian_point} fields, by loading from source into WKB. Done in #103691.
         */
        SPATIAL_POINTS_FROM_SOURCE,

        /**
         * Support for loading {@code geo_shape} and {@code cartesian_shape} fields. Done in #104269.
         */
        SPATIAL_SHAPES,

        /**
         * Do validation check on geo_point and geo_shape fields. Done in #128259.
         */
        GEO_VALIDATION,

        /**
         * Fold in spatial functions should return null for null input.
         */
        GEO_NULL_LITERALS_FOLDING,

        /**
         * Support for spatial aggregation {@code ST_CENTROID}. Done in #104269.
         */
        ST_CENTROID_AGG,

        /**
         * Support for spatial aggregation {@code ST_INTERSECTS}. Done in #104907.
         */
        ST_INTERSECTS,

        /**
         * Support for spatial aggregation {@code ST_CONTAINS} and {@code ST_WITHIN}. Done in #106503.
         */
        ST_CONTAINS_WITHIN,

        /**
         * Support for spatial aggregation {@code ST_DISJOINT}. Done in #107007.
         */
        ST_DISJOINT,

        /**
         * Support for spatial simplification {@code ST_SIMPLIFY}
         */
        ST_SIMPLIFY,

        /**
         * Support for named options ({@code quad_segs}, {@code endcap}, {@code join}, {@code mitre_limit})
         * on {@code ST_BUFFER}. Requires a wire-protocol bump, so gates new csv-spec tests away from
         * mixed-version clusters that pre-date the change.
         */
        ST_BUFFER_OPTIONS,

        /**
         * The introduction of the {@code VALUES} agg.
         */
        AGG_VALUES,

        /**
         * Expand the {@code VALUES} agg to cover spatial types.
         */
        AGG_VALUES_SPATIAL,

        /**
         * Accept unsigned longs on MAX and MIN aggregations.
         */
        AGG_MAX_MIN_UNSIGNED_LONG,

        /**
         * Accept unsigned longs on VALUES and SAMPLE aggregations.
         */
        AGG_VALUES_SAMPLE_UNSIGNED_LONG,

        /**
         * Does ESQL support async queries.
         */
        ASYNC_QUERY,

        /**
         * Does ESQL support FROM OPTIONS?
         */
        @Deprecated
        FROM_OPTIONS,

        /**
         * Cast string literals to a desired data type.
         */
        STRING_LITERAL_AUTO_CASTING,

        /**
         * Base64 encoding and decoding functions.
         */
        BASE64_DECODE_ENCODE,

        /**
         * Support for the :: casting operator
         */
        CASTING_OPERATOR,

        /**
         * Support for the ::date casting operator
         */
        CASTING_OPERATOR_FOR_DATE,

        /**
         * Support for the {@code ::tdigest} and {@code ::exponential_histogram} casting operators.
         */
        CASTING_OPERATOR_FOR_HISTOGRAM_TYPES,

        /**
         * Blocks can be labelled with {@link org.elasticsearch.compute.data.Block.MvOrdering#SORTED_ASCENDING} for optimizations.
         */
        MV_ORDERING_SORTED_ASCENDING,

        /**
         * Support for metrics counter fields
         */
        METRICS_COUNTER_FIELDS,

        /**
         * Cast string literals to a desired data type for IN predicate and more types for BinaryComparison.
         */
        STRING_LITERAL_AUTO_CASTING_EXTENDED,

        /**
         * Support for metadata fields.
         */
        METADATA_FIELDS,

        /**
         * Support for optional fields (might or might not be present in the mappings) using DEFAULT/NULLIFY only.
         * Compared to {@link #OPTIONAL_FIELDS_V5}, this does not enable support for LOAD.
         */
        OPTIONAL_FIELDS_NULLIFY_TECH_PREVIEW,

        /**
         * Fix incorrect detection of unmapped fields in nullify/load mode when unresolved attributes
         * match fields already present in the children's output.
         */
        OPTIONAL_FIELDS_FIX_UNMAPPED_FIELD_DETECTION,

        /**
         * Don't nullify aliases for Aggregate groupings.
         */
        OPTIONAL_FIELDS_NULLIFY_SKIP_GROUP_ALIASES,

        /**
         * Nullify unmapped fields in agg filters like {@code STATS agg_fun(field) WHERE field...}, even when
         * {@link org.elasticsearch.xpack.esql.analysis.Analyzer.ResolveRefs} marks the field as unresolvable with a custom error message.
         */
        OPTIONAL_FIELDS_DETECT_UNMAPPED_FIELDS_IN_AGG_FILTERS,

        /**
         * Fix for 500 error when querying multiple indices with {@code unmapped_fields="load"}.
         * See https://github.com/elastic/elasticsearch/issues/145555
         */
        OPTIONAL_FIELDS_FIX_UNMAPPED_LOAD_MULTI_INDEX_PATTERN,

        /**
         * Fix for flattened subfields not being nullified when {@code unmapped_fields="nullify"} is set.
         * See https://github.com/elastic/elasticsearch/issues/142616
         */
        OPTIONAL_FIELDS_FIX_NULLIFY_FLATTENED_SUBFIELD,

        /**
         * Fix for 500 return code when loading from {@code _source} (hence {@code KEYWORD}) and passing to a convert function that doesn't
         * take {@code KEYWORD}s.
         * See https://github.com/elastic/elasticsearch/issues/145998.
         */
        OPTIONAL_FIELDS_FIX_UNMAPPED_LOAD_CONVERT_FUNCTION,

        /**
         * Fix for {@code <no-fields>} leaking into plans when {@code unmapped_fields="load"} loads fields from an empty mapping.
         * See https://github.com/elastic/elasticsearch/issues/141990.
         */
        OPTIONAL_FIELDS_FIX_UNMAPPED_LOAD_EMPTY_MAPPING_NO_FIELDS,

        /**
         * Fix for LOOKUP JOIN and ENRICH failing when the match field has NULL type from unmapped field nullification.
         * See https://github.com/elastic/elasticsearch/issues/141827
         */
        OPTIONAL_FIELDS_FIX_NULL_MATCH_FIELD_IN_JOIN_AND_ENRICH,

        /**
         * Support for optional fields (might or might not be present in the mappings) using DEFAULT/NULLIFY/LOAD.
         * V2: Prevent pushing down filters and sorts to Lucene of potentially unmapped fields.
         * V3: Fix synthetic _source numeric load bug (#143916)
         * V4: Support for union type like resolution for load.
         * V5: Support for rejecting partially unmapped non-keywords unless cast or projected
         *     Support for rejecting loading subfields of flattened fields
         */
        OPTIONAL_FIELDS_V5,

        /**
         * Unconditionally load partially mapped keyword fields, whether they are mentioned in expressions or not.
         * <p>
         * Also, always load values of partially mapped fields from the indices where they are mapped.
         * <p>
         * Fixes https://github.com/elastic/elasticsearch/issues/141994
         * and https://github.com/elastic/elasticsearch/issues/145206
         */
        OPTIONAL_FIELDS_FIX_LOAD_PARTIALLY_MAPPED,

        /**
         * Implicit casting of PUNKs that have two types (or legs): KEYWORD by virtue of loading from _source, and exactly one other type
         * where mapped.
         *
         * See https://github.com/elastic/elasticsearch/issues/141995
         */
        OPTIONAL_FIELDS_UNMAPPED_LOAD_AUTO_CAST_TWO_LEGGED_PUNKS,

        /**
         * Fixes a bug when using an EVAL on the grouped by columns after a STATS.
         *
         * See https://github.com/elastic/elasticsearch/issues/152496.
         */
        OPTIONAL_FIELDS_UNMAPPED_EVAL_AFTER_STATS_FIX,

        /**
         * Fix for a {@code ClassCastException} when an explicitly cast or implicitly widened partially unmapped small numeric field.
         * See https://github.com/elastic/elasticsearch/issues/151525.
         */
        OPTIONAL_FIELDS_FIX_PARTIALLY_UNMAPPED_SMALL_NUMERIC,

        /**
         * Null-fallback under {@code unmapped_fields="load"}: full-text search functions are supported, and single-type partially
         * unmapped non-keyword fields (PUNKs) fall back to their mapped type, nullifying the unmapped rows -- matching the default
         * (no-load) behavior -- instead of being rejected. This also lets such fields be renamed and used in expressions.
         */
        OPTIONAL_FIELDS_UNMAPPED_LOAD_NULL_FALLBACK,

        /**
         * Bugfix: {@code IndexResolver.mergedMappings} crashed with {@code UnsupportedOperationException} when a keyword
         * field with multi-fields (e.g. {@code my_field.analyzed}) was partially unmapped across the queried indices and
         * {@code SET unmapped_fields="load"} was active. {@code PotentiallyUnmappedKeywordEsField} was constructed with
         * an immutable empty properties map, preventing child fields from being inserted.
         */
        OPTIONAL_FIELDS_FIX_LOAD_KEYWORD_WITH_MULTIFIELDS,

        /**
         * Don't implicitly cast a partially unmapped {@code dense_vector} field under {@code unmapped_fields="load"}.
         * See https://github.com/elastic/elasticsearch/issues/152184.
         */
        OPTIONAL_FIELDS_FIX_PARTIALLY_UNMAPPED_DENSE_VECTOR,

        /**
         * Warn when a partially unmapped field with a single non-KEYWORD mapped type is referenced explicitly, but its type has no
         * KEYWORD converter and so cannot be loaded from _source: it falls back to null in the indices where it is unmapped.
         */
        OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK,

        /**
         * Emit a single, shorter warning for all partially unmapped fields from {@link #OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK},
         * listing a bounded number of field names, instead of one warning per field.
         * See https://github.com/elastic/elasticsearch/issues/161968.
         */
        OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK_COMBINED,

        /**
         * With {@code unmapped_fields="nullify"} or {@code "load"}, a {@code DROP} wildcard that matches no field is a no-op
         * instead of failing with "No matches found for pattern".
         * See https://github.com/elastic/elasticsearch/issues/143226
         */
        OPTIONAL_FIELDS_DROP_NON_MATCHING_PATTERN_NOOP,

        /**
         * Fixes count on an unmapped field. Previously, it tried to push down a query filter on the unmapped field, leading to a 0-count
         * since the field isn't mapped.
         * See https://github.com/elastic/elasticsearch/issues/152884.
         */
        OPTIONAL_FIELDS_FIX_COUNT_ON_UNMAPPED,

        /**
         * Auto-cast a partially unmapped small-numeric field (e.g., {@code short}) to its widened type (e.g., {@code integer}) under
         * {@code unmapped_fields="load"}, so the unmapped leg loads from _source instead of falling back to null.
         * See https://github.com/elastic/elasticsearch/issues/152997.
         */
        OPTIONAL_FIELDS_FIX_IMPLICIT_CAST_ON_SMALL_NUMERIC_PUNK,

        /**
         * Support specifically for *just* the _index METADATA field. Used by CsvTests, since that is the only metadata field currently
         * supported.
         */
        INDEX_METADATA_FIELD,

        /**
         * Support for timespan units abbreviations
         */
        TIMESPAN_ABBREVIATIONS,

        /**
         * Support metrics counter types
         */
        COUNTER_TYPES,

        /**
         * support for MV_CONTAINS function
         * <a href="https://github.com/elastic/elasticsearch/pull/133099/">Add MV_CONTAINS function #133099</a>
         */
        FN_MV_CONTAINS_V1,

        /**
         * Fixes for multiple functions not serializing their source, and emitting warnings with wrong line number and text.
         */
        FUNCTIONS_SOURCE_SERIALIZATION_WARNINGS,

        /**
         * All functions that take TEXT should never emit TEXT, only KEYWORD. #114334
         */
        FUNCTIONS_NEVER_EMIT_TEXT,

        /**
         * Support for the {@code INLINESTATS} syntax.
         */
        INLINESTATS(),

        /**
         * Support for the expressions in grouping in {@code INLINESTATS} syntax.
         */
        INLINESTATS_V2(),

        /**
         * Support for aggregation function {@code TOP}.
         */
        AGG_TOP,

        /**
         * Support for booleans in aggregations {@code MAX} and {@code MIN}.
         */
        AGG_MAX_MIN_BOOLEAN_SUPPORT,

        /**
         * Support for ips in aggregations {@code MAX} and {@code MIN}.
         */
        AGG_MAX_MIN_IP_SUPPORT,

        /**
         * Support for strings in aggregations {@code MAX} and {@code MIN}.
         */
        AGG_MAX_MIN_STRING_SUPPORT,

        /**
         * Support for booleans in {@code TOP} aggregation.
         */
        AGG_TOP_BOOLEAN_SUPPORT,

        /**
         * Support for ips in {@code TOP} aggregation.
         */
        AGG_TOP_IP_SUPPORT,

        /**
         * Support for {@code keyword} and {@code text} fields in {@code TOP} aggregation.
         */
        AGG_TOP_STRING_SUPPORT,

        /**
         * Make optional the order field in the TOP agg command, and default it to "ASC".
         */
        AGG_TOP_WITH_OPTIONAL_ORDER_FIELD,

        /**
         * Support for the extra "map" field in {@code TOP} aggregation.
         */
        AGG_TOP_WITH_OUTPUT_FIELD,

        /**
         * Fix for a bug when surrogating a {@code TOP}  with limit 1 and output field.
         */
        FIX_AGG_TOP_WITH_OUTPUT_FIELD_SURROGATE,

        /**
         * {@code CASE} properly handling multivalue conditions.
         */
        CASE_MV,

        /**
         * {@code CASE} folding with DATE_PERIOD and TIME_DURATION return types.
         */
        CASE_FOLD_TEMPORAL_AMOUNT,

        /**
         * Partial folding of {@code CASE} keeps the KEYWORD type declared at analysis time when the
         * surviving branch is TEXT, instead of letting the plan output drift to TEXT. See #154278.
         */
        FIX_CASE_PARTIAL_FOLD_KEYWORD_TYPE,

        /**
         * Support for loading values over enrich. This is supported by all versions of ESQL but not
         * the unit test CsvTests.
         */
        ENRICH_LOAD,

        /**
         * Test-only capability since loading a value from a flattened field is possible using the unmapped field infrastructure, but
         * is only supported by full integration tests. So this capability is used to disable some tests in CsvTests.
         */
        LOAD_FLATTENED_FIELD,

        /**
         * Fields absorbed into the implicit {@code _unmapped} sink of a strict columnar index load under {@code SET unmapped_fields="load"}
         * from the sink's doc values. As for a key of a mapped flattened field, they are keywords and their values are sorted and
         * deduplicated. A field below a nested object is still read from {@code _source}. V2: the sink is opted into with a root
         * {@code dynamic: flattened}, which the test datasets set and a node of the first version rejects.
         */
        FLATTENED_UNMAPPED_SINK_LOAD_V2(FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG),

        /**
         * Support for the {@code flattened} data type in ES|QL, which loads flattened fields as JSON objects.
         */
        FLATTENED_DATATYPE,

        /**
         * Flattened field keys are returned in alphabetical order.
         */
        FLATTENED_DATATYPE_SORTED_KEYS,

        /**
         * Flattened fields apply {@code null_value} replacement when loading from {@code _source},
         * matching the doc-values behaviour applied at index time.
         */
        FLATTENED_DATATYPE_NULL_VALUE,

        /**
         * Support for the {@code field_extract} function, which reads a sub-key from a {@code flattened} field root.
         */
        FIELD_EXTRACT_FUNCTION,

        /**
         * Pushdown optimizations for {@code field_extract(<flattened root>, "<literal key>")}: block-loader
         * fusion that reads the keyed sub-field's doc values directly, and Lucene query pushdown for
         * {@code ==}, {@code !=}, {@code IN}, the four range comparators ({@code >}, {@code >=},
         * {@code <}, {@code <=}), and closed ranges (combined {@code >=}/{@code <=}, equivalent to
         * {@code BETWEEN}) against the same shape. The one-sided range forms rely on the keyed
         * flattened mapper substituting a key-prefix sentinel for the open bound so the resulting
         * Lucene query stays inside the open key's portion of the term namespace. Tests that
         * depend on the fused multi-value output or on the {@code SingleValueQuery} warning text
         * must require this capability so they skip on mixed clusters where any data node still
         * runs the per-row evaluator.
         */
        FIELD_EXTRACT_FLATTENED_PUSHDOWN,

        /**
         * The per-row evaluator for {@code field_extract(<flattened root>, "<key>")} returns a multi-value
         * keyword block for an array sub-field, a JSON-string keyword for a nested-object sub-field, and a
         * null position for {@code VALUE_NULL}, instead of always going through {@code parser.text()} (which
         * threw on every non-scalar value). Tests that exercise the parse path on a non-scalar sub-field
         * must require this capability so they skip on mixed clusters where any data node still runs the
         * pre-fix evaluator and would surface the legacy {@code Expected text at &lt;line&gt;:&lt;col&gt;
         * but found START_ARRAY} warning instead of the new value.
         */
        FIELD_EXTRACT_RETURNS_MULTI_VALUE,

        /**
         * {@code field_extract(<flattened root>, "<key>")} returns the sub-field's value for an explicitly
         * mapped sub-key (one declared under {@code properties}) instead of {@code null}. Mapped sub-keys are
         * no longer fused into the keyed block loader nor pushed to a Lucene query - the keyed channel never
         * stores them, and a typed-field query would apply different comparison semantics than the keyword
         * evaluator - so they always go through the per-row evaluator over the merged flattened root. This
         * makes the result independent of whether the optimizer pushed the call. Tests that assert the value
         * (rather than {@code null}) for a mapped sub-key, or that a mapped-key comparison is not pushed to
         * Lucene, must require this capability so they skip on mixed clusters where any data node still fuses
         * mapped sub-keys and returns {@code null}.
         */
        FIELD_EXTRACT_MAPPED_SUBFIELD_RETURNS_VALUE,

        /**
         * A {@code flattened} root that declares mapped sub-fields (e.g. {@code KEEP attributes}) is always loaded
         * from {@code _source}, producing one canonical stringly-typed blob on every loading path: every leaf is a
         * string (a mapped {@code long} sub-field reads back as {@code "200"}, not the native {@code 200}) and every
         * key is present, including a bare {@code text} sub-field that has no doc values and so could never be rebuilt
         * by the doc-values root loader. Direct access to the typed sub-field column (e.g. {@code attributes.status_code}
         * or {@code attributes.message}) is unaffected and still returns the native value. Tests that pin this blob
         * shape must require this capability so they skip on mixed clusters where an older data node still builds the
         * root from doc values, rendering mapped sub-fields with their native type and dropping a bare text sub-field.
         */
        FLATTENED_ROOT_STRINGIFIES_MAPPED_SUBFIELDS,

        /**
         * Optimization for ST_CENTROID changed some results in cartesian data. #108713
         */
        ST_CENTROID_AGG_OPTIMIZED,

        /**
         * Where one index maps a name as an object and another as a field, the column has the type of the field and is {@code null}
         * in the index of the object.
         */
        OBJECTS_ARE_NOT_FIELDS,

        /**
         * A name under a {@code flattened} field is a field, the key of that name. Its type is that of the field other indices map
         * there, or {@code keyword} if none does.
         */
        FLATTENED_KEYS(EsqlPlugin.FLATTENED_KEYS_FEATURE_FLAG),

        /**
         * A name under a {@code flattened} column that is not a column is read from the value of the most specific such column in
         * scope, also after a {@code RENAME}, a {@code LOOKUP JOIN}, an {@code ENRICH} or a {@code STATS}.
         */
        FLATTENED_KEY_READS(EsqlPlugin.FLATTENED_KEYS_FEATURE_FLAG),

        /**
         * The root of a {@code flattened} field has no value that {@code ignore_above} left out, as a {@code keyword} field.
         */
        FLATTENED_ROOT_DROPS_IGNORED_VALUES,

        /**
         * A field that field caps returns only as the parent path of a name the query uses is not one of the query's fields, unless
         * it holds the names below it. Only {@link #FLATTENED_KEYS} asks for parent paths outside {@code unmapped_fields="load"}.
         */
        PARENT_PATHS_ARE_NOT_FIELDS(FLATTENED_KEYS.isEnabled()),

        /**
         * Support for requesting the "_ignored" metadata field.
         */
        METADATA_IGNORED_FIELD,

        /**
         * LOOKUP command with
         * - tables using syntax {@code "tables": {"type": [<values>]}}
         * - fixed variable shadowing
         * - fixed Join.references(), requiring breaking change to Join serialization
         */
        LOOKUP_V4(Build.current().isSnapshot()),

        /**
         * Support for requesting the "REPEAT" command.
         */
        REPEAT,

        /**
         * Cast string literals to datetime in addition and subtraction when the other side is a date or time interval.
         */
        STRING_LITERAL_AUTO_CASTING_TO_DATETIME_ADD_SUB,

        /**
         * Support implicit casting for union typed fields that are mixed with date and date_nanos type.
         */
        IMPLICIT_CASTING_DATE_AND_DATE_NANOS,

        /**
         * Support for named or positional parameters in EsqlQueryRequest.
         */
        NAMED_POSITIONAL_PARAMETER,

        /**
         * Support multiple field mappings if appropriate conversion function is used (union types)
         */
        UNION_TYPES,

        /**
         * Support for function {@code ST_DISTANCE}. Done in #108764.
         */
        ST_DISTANCE,

        /** Support for function {@code ST_EXTENT_AGG}. */
        ST_EXTENT_AGG,

        /** Optimization of ST_EXTENT_AGG with doc-values as IntBlock. */
        ST_EXTENT_AGG_DOCVALUES,

        /** Fix to bug with spatial aggregations not properly supporting the WHERE clause. Fixes #142329. */
        SPATIAL_AGGS_FILTERING,

        /**
         * Fix determination of CRS types in spatial functions when folding.
         */
        SPATIAL_FUNCTIONS_FIX_CRSTYPE_FOLDING,

        /**
         * Enable spatial predicate functions to support multi-values. Done in #112063.
         */
        SPATIAL_PREDICATES_SUPPORT_MULTIVALUES,

        /**
         * Enable spatial distance function to support multi-values. Done in #114836.
         */
        SPATIAL_DISTANCE_SUPPORTS_MULTIVALUES,

        /**
         * Support a number of fixes and enhancements to spatial distance pushdown. Done in #112938.
         */
        SPATIAL_DISTANCE_PUSHDOWN_ENHANCEMENTS,

        /**
         * Supports splitting time-series queries into {@code _tsid} ranges.
         */
        SPLIT_TIME_SERIES_QUERIES,

        /**
         * Fix for a bug where {@code ST_DISTANCE} threw a {@code ClassCastException} when both its
         * {@code geo_point} or {@code cartesian_point} arguments were extracted from doc-values
         * simultaneously.
         */
        FIX_ST_DISTANCE_DOC_VALUES_AND_DOC_VALUES,

        /**
         * Fix for spatial centroid when no records are found.
         */
        SPATIAL_CENTROID_NO_RECORDS,

        /**
         * Support for ST_CENTROID_AGG aggregation on geo_shape and cartesian_shape fields.
         */
        ST_CENTROID_AGG_SHAPES,

        /**
         * Support for ST_CENTROID_AGG aggregation on shapes from doc-values.
         */
        ST_CENTROID_AGG_SHAPES_DOC_VALUES,

        /**
         * Fix for a bug where {@code TO_STRING} (and other non-spatial functions) applied to a spatial
         * field like {@code geo_point} would throw a {@code ClassCastException} when the field was also
         * consumed by a spatial aggregation or spatial function that triggered the doc-values extraction
         * optimization in {@code SpatialDocValuesExtraction}. The optimization changed the field's block
         * type from {@code BytesRefBlock} (WKB from source) to {@code LongBlock} (doc-values encoding),
         * but did not inform non-spatial evaluators like {@code ToStringFromGeoPointEvaluator}.
         * See <a href="https://github.com/elastic/elasticsearch/issues/141300">#141300</a>.
         */
        FIX_SPATIAL_DOC_VALUES_NON_SPATIAL_EVAL,

        /**
         * Support ST_ENVELOPE function (and related ST_XMIN, etc.).
         */
        ST_ENVELOPE,

        /**
         * Fix ST_ENVELOPE to support multi-values and doc-values.
         */
        ST_ENVELOPE_MV_FIX,

        /**
         * Support ST_NPOINTS function.
         */
        ST_NPOINTS,

        /**
         * Support ST_GEOHASH, ST_GEOTILE and ST_GEOHEX functions
         */
        SPATIAL_GRID,

        /**
         * Support geohash, geotile and geohex data types. Done in #129581
         */
        SPATIAL_GRID_TYPES,

        /**
         * Support geohash, geotile and geohex in ST_INTERSECTS and ST_DISJOINT. Done in #133546
         */
        SPATIAL_GRID_INTERSECTS,

        /**
         * Support geo_shape in ST_GEOHASH, ST_GEOTILE and ST_GEOHEX functions.
         * The grid cell is calculated from the centroid of the shape.
         */
        SPATIAL_GRID_GEO_SHAPE,

        /**
         * Fix to GROK and DISSECT that allows extracting attributes with the same name as the input
         * https://github.com/elastic/elasticsearch/issues/110184
         */
        GROK_DISSECT_MASKING,

        /**
         * Support for quoting index sources in double quotes.
         */
        DOUBLE_QUOTES_SOURCE_ENCLOSING,

        /**
         * Support for WEIGHTED_AVG function.
         */
        AGG_WEIGHTED_AVG,

        /**
         * Fix for union-types when aggregating over an inline conversion with casting operator. Done in #110476.
         */
        UNION_TYPES_AGG_CAST,

        /**
         * When pushing down {@code STATS count(field::type)} for a union type field, we wrongly used a synthetic attribute name in the
         * query instead of the actual field name. This led to 0 counts instead of the correct result.
         */
        FIX_COUNT_PUSHDOWN_FOR_UNION_TYPES,

        /**
         * Fix to GROK validation in case of multiple fields with same name and different types
         * https://github.com/elastic/elasticsearch/issues/110533
         */
        GROK_VALIDATION,

        /**
         * Fix for union-types when aggregating over an inline conversion with conversion function. Done in #110652.
         */
        UNION_TYPES_INLINE_FIX,

        /**
         * Fix for union-types when sorting a type-casted field. We changed how we remove synthetic union-types fields.
         */
        UNION_TYPES_REMOVE_FIELDS,

        /**
         * Fix for union-types when renaming unrelated columns.
         * https://github.com/elastic/elasticsearch/issues/111452
         */
        UNION_TYPES_FIX_RENAME_RESOLUTION,

        /**
         * Execute `RENAME` operations sequentially from left to right,
         * see <a href="https://github.com/elastic/elasticsearch/issues/122250"> ESQL: Align RENAME behavior with EVAL for sequential processing #122250 </a>
         */
        RENAME_SEQUENTIAL_PROCESSING,

        /**
         * Support for assignment in RENAME, besides the use of `AS` keyword.
         */
        RENAME_ALLOW_ASSIGNMENT,

        /**
         * Support for removing empty attribute in merging output.
         * See <a href="https://github.com/elastic/elasticsearch/issues/126392"> ESQL: EVAL after STATS produces an empty column #126392 </a>
         */
        REMOVE_EMPTY_ATTRIBUTE_IN_MERGING_OUTPUT,

        /**
         * Support for retain aggregate when grouping.
         * See <a href="https://github.com/elastic/elasticsearch/issues/126026"> ES|QL: columns not projected away despite KEEP #126026 </a>
         */
        RETAIN_AGGREGATE_WHEN_GROUPING,

        /**
         * Fix for union-types when some indexes are missing the required field. Done in #111932.
         */
        UNION_TYPES_MISSING_FIELD,

        /**
         * Fix for widening of short numeric types in union-types. Done in #112610
         */
        UNION_TYPES_NUMERIC_WIDENING,

        /**
         * Fix for resolving union type casts past projections (KEEP) and MV_EXPAND operations.
         * Ensures that casting a union type field works correctly when the field has been projected
         * and expanded through MV_EXPAND. See #137923
         */
        UNION_TYPES_RESOLVE_PAST_PROJECTIONS,

        /**
         * Fix a parsing issue where numbers below Long.MIN_VALUE threw an exception instead of parsing as doubles.
         * see <a href="https://github.com/elastic/elasticsearch/issues/104323"> Parsing large numbers is inconsistent #104323 </a>
         */
        FIX_PARSING_LARGE_NEGATIVE_NUMBERS,

        /**
         * Fix precision of scaled_float field values retrieved from stored source
         * see <a href="https://github.com/elastic/elasticsearch/issues/122547"> Slight inconsistency in ESQL using scaled_float field #122547 </a>
         */
        FIX_PRECISION_OF_SCALED_FLOAT_FIELDS,

        /**
         * Fix the status code returned when trying to run count_distinct on the _source type (which is not supported).
         * see <a href="https://github.com/elastic/elasticsearch/issues/105240">count_distinct(_source) returns a 500 response</a>
         */
        FIX_COUNT_DISTINCT_SOURCE_ERROR,

        /**
         * Use RangeQuery for BinaryComparison on DateTime fields.
         */
        RANGEQUERY_FOR_DATETIME,

        /**
         * Enforce strict type checking on ENRICH range types, and warnings for KEYWORD parsing at runtime. Done in #115091.
         */
        ENRICH_STRICT_RANGE_TYPES,

        /**
         * Fix for non-unique attribute names in ROW and logical plans.
         * https://github.com/elastic/elasticsearch/issues/110541
         */
        UNIQUE_NAMES,

        /**
         * Make attributes of GROK/DISSECT adjustable and fix a shadowing bug when pushing them down past PROJECT.
         * https://github.com/elastic/elasticsearch/issues/108008
         */
        FIXED_PUSHDOWN_PAST_PROJECT,

        /**
         * When resolving renames, consider all {@code Attribute}s in the plan, not just the {@code ReferenceAttribute}s.
         */
        FIXED_PUSHDOWN_PAST_PROJECT_WITH_ATTRIBUTES_RESOLUTION,

        /**
         * Adds the {@code MV_PSERIES_WEIGHTED_SUM} function for converting sorted lists of numbers into
         * a bounded score. This is a generalization of the
         * <a href="https://en.wikipedia.org/wiki/Riemann_zeta_function">riemann zeta function</a> but we
         * don't name it that because we don't support complex numbers and don't want to make folks think
         * of mystical number theory things. This is just a weighted sum that is adjacent to magic.
         */
        MV_PSERIES_WEIGHTED_SUM,

        /**
         * Support for match operator as a colon. Previous support for match operator as MATCH has been removed
         */
        MATCH_OPERATOR_COLON,

        /**
         * Removing support for the {@code META} keyword.
         */
        NO_META,

        /**
         * Add CombineBinaryComparisons rule.
         */
        COMBINE_BINARY_COMPARISONS,

        /**
         * Support for nanosecond dates as a data type
         */
        DATE_NANOS_TYPE(),

        /**
         * Support for to_date_nanos function
         */
        TO_DATE_NANOS(),

        /**
         * Support for date nanos type in binary comparisons
         */
        DATE_NANOS_BINARY_COMPARISON(),

        /**
         * Support for mixed comparisons between nanosecond and millisecond dates
         */
        DATE_NANOS_COMPARE_TO_MILLIS(),
        /**
         * Support implicit casting of strings to date nanos
         */
        DATE_NANOS_IMPLICIT_CASTING(),
        /**
         * Support Least and Greatest functions on Date Nanos type
         */
        LEAST_GREATEST_FOR_DATENANOS(),
        /**
         * support date extract function for date nanos
         */
        DATE_NANOS_DATE_EXTRACT(),
        /**
         * Support add and subtract on date nanos
         */
        DATE_NANOS_ADD_SUBTRACT(),
        /**
         * Support for date_trunc function on date nanos type
         */
        DATE_TRUNC_DATE_NANOS(),

        /**
         * Support date nanos values as the field argument to bucket
         */
        DATE_NANOS_BUCKET(),

        /**
         * support aggregations on date nanos
         */
        DATE_NANOS_AGGREGATIONS(),

        /**
         * Support the {@link org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In} operator for date nanos
         */
        DATE_NANOS_IN_OPERATOR(),
        /**
         * Support running date format function on nanosecond dates
         */
        DATE_NANOS_DATE_FORMAT(),
        /**
         * support date diff function on date nanos type, and mixed nanos/millis
         */
        DATE_NANOS_DATE_DIFF(),
        /**
         * Indicates that https://github.com/elastic/elasticsearch/issues/125439 (incorrect lucene push down for date nanos) is fixed
         */
        FIX_DATE_NANOS_LUCENE_PUSHDOWN_BUG(),
        /**
         * Fixes a bug where dates are incorrectly formatted if a where clause compares nanoseconds to both milliseconds and nanoseconds,
         * e.g. {@code WHERE millis > to_datenanos("2023-10-23T12:15:03.360103847") AND millis < to_datetime("2023-10-23T13:53:55.832")}
         */
        FIX_DATE_NANOS_MIXED_RANGE_PUSHDOWN_BUG(),

        /**
         * Support for date nanos in lookup join. Done in #127962
         */
        DATE_NANOS_LOOKUP_JOIN,

        /**
         * DATE_PARSE supports reading timezones
         */
        DATE_PARSE_TZ(),

        /**
         * Support for datetime in least and greatest functions
         */
        LEAST_GREATEST_FOR_DATES,

        /**
         * Support CIDRMatch in CombineDisjunctions rule.
         */
        COMBINE_DISJUNCTIVE_CIDRMATCHES,

        /**
         * Support sending HTTP headers about the status of an async query.
         */
        ASYNC_QUERY_STATUS_HEADERS,

        /**
         * Fix async headers not being sent on "get" requests
         */
        ASYNC_QUERY_STATUS_HEADERS_FIX,

        /**
         * Consider the upper bound when computing the interval in BUCKET auto mode.
         */
        BUCKET_INCLUSIVE_UPPER_BOUND,

        /**
         * Enhanced DATE_TRUNC with arbitrary month and year intervals. (#120302)
         */
        DATE_TRUNC_WITH_ARBITRARY_INTERVALS,

        /**
         * Changed error messages for fields with conflicting types in different indices.
         */
        SHORT_ERROR_MESSAGES_FOR_UNSUPPORTED_FIELDS,

        /**
         * Support for the whole number spans in BUCKET function.
         */
        BUCKET_WHOLE_NUMBER_AS_SPAN,

        /**
         * Expose resolved bucket interval in {@code _meta} on {@code BUCKET} grouping columns, gated behind the
         * {@code SET column_metadata=true} setting. Without the setting, non-approximation metadata is omitted.
         */
        COLUMN_METADATA_BUCKET_V2,

        /**
         * Allow mixed numeric types in coalesce
         */
        MIXED_NUMERIC_TYPES_IN_COALESCE,

        /**
         * Support for requesting the "SPACE" function.
         */
        SPACE,

        /**
         * Support explicit casting from string literal to DATE_PERIOD or TIME_DURATION.
         */
        CAST_STRING_LITERAL_TO_TEMPORAL_AMOUNT,

        /**
         * Supported the text categorization function "CATEGORIZE".
         */
        CATEGORIZE_V6,

        /**
         * Support for multiple groupings in "CATEGORIZE".
         */
        CATEGORIZE_MULTIPLE_GROUPINGS,
        /**
         * QSTR function
         */
        QSTR_FUNCTION,
        /**
         * Guards a fix for the boost parameter in QueryString queries
         */
        QSTR_FUNCTION_BOOST_FIX,
        /**
         * MATCH function
         */
        MATCH_FUNCTION,

        /**
         * KQL function
         */
        KQL_FUNCTION,

        /**
         * Support for optional parameters in KQL function (case_insensitive, time_zone, default_field, boost).
         */
        KQL_FUNCTION_OPTIONS,

        /**
         * Hash function
         */
        HASH_FUNCTION,
        /**
         * Hash function aliases such as MD5
         */
        HASH_FUNCTION_ALIASES_V1,

        /**
         * Don't optimize CASE IS NOT NULL function by not requiring the fields to be not null as well.
         * https://github.com/elastic/elasticsearch/issues/112704
         */
        FIXED_WRONG_IS_NOT_NULL_CHECK_ON_CASE,

        /**
         * Compute year differences in full calendar years.
         */
        DATE_DIFF_YEAR_CALENDARIAL,

        /**
         * Fix sorting not allowed on _source and counters.
         */
        SORTING_ON_SOURCE_AND_COUNTERS_FORBIDDEN,

        /**
         * Fix sorting not allowed on histogram and _tsid.
         */
        SORTING_ON_HISTOGRAM_AND_TSID_FORBIDDEN,

        /**
         * Fix {@code SORT} when the {@code _source} field is not a sort key but
         * <strong>is</strong> being returned.
         */
        SORT_RETURNING_SOURCE_OK,

        /**
         * _source field mapping directives: https://www.elastic.co/guide/en/elasticsearch/reference/current/mapping-source-field.html
         */
        SOURCE_FIELD_MAPPING,

        /**
         * Support for field aliases in mappings. Used by tests, since this was feature wasn't always supported by CsvTests.
         */
        FIELD_ALIAS_SUPPORT,

        /**
         * Allow filter per individual aggregation.
         */
        PER_AGG_FILTERING,

        /**
         * Fix {@link #PER_AGG_FILTERING} grouped by ordinals.
         */
        PER_AGG_FILTERING_ORDS,

        /**
         * Support for {@code STD_DEV} aggregation.
         */
        STD_DEV,

        /**
         * Fix for https://github.com/elastic/elasticsearch/issues/114714
         */
        FIX_STATS_BY_FOLDABLE_EXPRESSION,

        /**
         * Adding stats for functions (stack telemetry)
         */
        FUNCTION_STATS,
        /**
         * Fix for an optimization that caused wrong results
         * https://github.com/elastic/elasticsearch/issues/115281
         */
        FIX_FILTER_PUSHDOWN_PAST_STATS,

        /**
         * Send warnings on STATS alias collision
         * https://github.com/elastic/elasticsearch/issues/114970
         */
        STATS_ALIAS_COLLISION_WARNINGS,

        /**
         * This enables 60_usage.yml "Basic ESQL usage....snapshot" version test. See also the next capability.
         */
        SNAPSHOT_TEST_FOR_TELEMETRY_V2(Build.current().isSnapshot()),

        /**
         * This enables 60_usage.yml "Basic ESQL usage....non-snapshot" version test. See also the previous capability.
         */
        NON_SNAPSHOT_TEST_FOR_TELEMETRY_V2(Build.current().isSnapshot() == false),

        /**
         * Support simplified syntax for named parameters for field and function names.
         */
        NAMED_PARAMETER_FOR_FIELD_AND_FUNCTION_NAMES_SIMPLIFIED_SYNTAX(),

        /**
         * Fix pushdown of LIMIT past MV_EXPAND
         */
        ADD_LIMIT_INSIDE_MV_EXPAND,

        DELAY_DEBUG_FN(Build.current().isSnapshot()),

        /** Capability for remote metadata test */
        METADATA_FIELDS_REMOTE_TEST(false),
        /**
         * WIP on Join planning
         * - Introduce BinaryPlan and co
         * - Refactor INLINESTATS and LOOKUP as a JOIN block
         */
        JOIN_PLANNING_V1(Build.current().isSnapshot()),

        /**
         * Support implicit casting from string literal to DATE_PERIOD or TIME_DURATION.
         */
        IMPLICIT_CASTING_STRING_LITERAL_TO_TEMPORAL_AMOUNT,

        /**
         * When multiple aliases are defined in a single EVAL, an implicit CASTing is missed because of a premature exit due
         * to failing to immediately resolve a field referenced in one of the EVALed aliases.
         * See <a href="https://github.com/elastic/elasticsearch/issues/155979">#155979</a>.
         */
        FIX_MISSED_IMPLICIT_CASTING_INSIDE_INTERLEAVED_EVALS,

        /**
         * LOOKUP JOIN
         */
        JOIN_LOOKUP_V12,

        /**
         * {@code LEFT OUTER JOIN} on a subquery, as in {@code FROM a | LEFT OUTER JOIN (FROM b | ...) ON key}.
         */
        JOIN_ON_SUBQUERY(Build.current().isSnapshot()),

        /**
         * {@code INNER JOIN} on a subquery, as in {@code FROM a | INNER JOIN (FROM b | ...) ON key}.
         */
        INNER_JOIN_ON_SUBQUERY(JOIN_ON_SUBQUERY.isEnabled()),

        /**
         * {@code LEFT OUTER JOIN} and {@code INNER JOIN} on a subquery with remote clusters or linked projects on either side. A
         * join whose left side reads a remote index runs on the coordinator.
         */
        JOIN_ON_SUBQUERY_REMOTE(JOIN_ON_SUBQUERY.isEnabled()),

        /**
         * The short forms of a JOIN on a subquery: {@code LEFT JOIN} for {@code LEFT OUTER JOIN}, {@code JOIN} for {@code INNER JOIN},
         * and a bare name for a subquery that only reads it, as in {@code FROM a | JOIN b ON key} for
         * {@code FROM a | INNER JOIN (FROM b) ON key}. The name can be an index, view, dataset or named subquery, as in {@code FROM}.
         */
        JOIN_ON_SUBQUERY_SHORT_FORMS(JOIN_ON_SUBQUERY.isEnabled()),

        /**
         * A {@code JOIN} on a subquery under every {@code unmapped_fields} mode. The subquery is a scope of its own: a name after the
         * join that neither side outputs is nullified or loaded on the left side only, a name inside the subquery follows the mode
         * there, and under {@code LOAD_ALL} the {@code _unmapped_fields} column comes from the left side only.
         */
        JOIN_ON_SUBQUERY_UNMAPPED_FIELDS(JOIN_ON_SUBQUERY.isEnabled()),

        /**
         * A filter on subquery columns after a {@code JOIN} on a subquery runs inside the subquery when the join is, or can become, an
         * {@code INNER} join. It then sees every row of the subquery, so its warnings can come from rows that no left row matches.
         */
        JOIN_ON_SUBQUERY_FILTER_PUSHDOWN(JOIN_ON_SUBQUERY.isEnabled()),

        /**
         * LOOKUP JOIN with TEXT fields on the right (right side of the join) (#119473)
         */
        LOOKUP_JOIN_TEXT(JOIN_LOOKUP_V12.isEnabled()),

        /**
         * LOOKUP JOIN skipping MVs and sending warnings (https://github.com/elastic/elasticsearch/issues/118780)
         */
        JOIN_LOOKUP_SKIP_MV_WARNINGS(JOIN_LOOKUP_V12.isEnabled()),

        /**
         * Fix for async operator sometimes completing the driver without emitting the stored warnings
         */
        ASYNC_OPERATOR_WARNINGS_FIX,

        /**
         * Fix pushing down LIMIT past LOOKUP JOIN in case of multiple matching join keys.
         */
        JOIN_LOOKUP_FIX_LIMIT_PUSHDOWN(JOIN_LOOKUP_V12.isEnabled()),

        /**
         * Fix for https://github.com/elastic/elasticsearch/issues/117054
         */
        FIX_NESTED_FIELDS_NAME_CLASH_IN_INDEXRESOLVER,

        /**
         * Fix for https://github.com/elastic/elasticsearch/issues/114714, again
         */
        FIX_STATS_BY_FOLDABLE_EXPRESSION_2,

        /**
         * Support the "METADATA _score" directive to enable _score column.
         */
        METADATA_SCORE,

        /**
         * Additional types for match function and operator
         */
        MATCH_ADDITIONAL_TYPES,

        /**
         * Fix for regex folding with case-insensitive pattern https://github.com/elastic/elasticsearch/issues/118371
         */
        FIXED_REGEX_FOLD,

        /**
         * Full text functions can be used in disjunctions
         */
        FULL_TEXT_FUNCTIONS_DISJUNCTIONS,

        /**
         * Change field caps response for semantic_text fields to be reported as text
         */
        SEMANTIC_TEXT_FIELD_CAPS,

        /**
         * Support named argument for function in map format.
         */
        OPTIONAL_NAMED_ARGUMENT_MAP_FOR_FUNCTION(Build.current().isSnapshot()),

        /**
         * Disabled support for index aliases in lookup joins
         */
        LOOKUP_JOIN_NO_ALIASES(JOIN_LOOKUP_V12.isEnabled()),

        /**
         * Full text functions can be used in disjunctions as they are implemented in compute engine
         */
        FULL_TEXT_FUNCTIONS_DISJUNCTIONS_COMPUTE_ENGINE,

        /**
         * Support match options in match function
         */
        MATCH_FUNCTION_OPTIONS,

        /**
         * Support options in the query string function.
         */
        QUERY_STRING_FUNCTION_OPTIONS,

        /**
         * Enable aggregate_metric_double in non-snapshot builds
         */
        AGGREGATE_METRIC_DOUBLE_V0,

        /**
         * Support running all aggregations on aggregate_metric_double using the default metric
         */
        AGGREGATE_METRIC_DOUBLE_DEFAULT_METRIC,

        /**
         * Support avg as a possible default metric for aggregate_metric_double
         */
        AGGREGATE_METRIC_DOUBLE_AVG_AS_DEFAULT_METRIC,

        /**
         * Return 0 (instead of null) for count on AMD when there are no rows
         */
        AGGREGATE_METRIC_DOUBLE_NO_ROWS_COUNT_0,

        /**
         * Support binary operators for aggregate_metric_double
         */
        AGGREGATE_METRIC_DOUBLE_BINARY_OPERATORS,

        /**
         * Support change point detection "CHANGE_POINT".
         */
        CHANGE_POINT,

        /**
         * Fix for https://github.com/elastic/elasticsearch/issues/120817
         * and https://github.com/elastic/elasticsearch/issues/120803
         * Support for queries that have multiple SORTs that cannot become TopN
         */
        REMOVE_REDUNDANT_SORT,

        /**
         * Fixes a series of issues with inlinestats which had an incomplete implementation after lookup and inlinestats
         * were refactored.
         */
        INLINESTATS_V11,

        /**
         * Renamed `INLINESTATS` to `INLINE STATS`.
         */
        INLINE_STATS,

        /**
         * Added support for having INLINE STATS preceded by a SORT clause, now executable in certain cases.
         */
        INLINE_STATS_PRECEEDED_BY_SORT,

        /**
         * Support partial_results
         */
        SUPPORT_PARTIAL_RESULTS,

        /**
         * Support for RERANK command
         */
        RERANK,

        /**
         * Support for COMPLETION command
         */
        COMPLETION,
        /**
         * Support for the DENSE_VECTOR command.
         */
        DENSE_VECTOR_COMMAND,
        /**
         * Adds the {@code type} option (text|image) and endpoint-driven multimodal routing to the DENSE_VECTOR command.
         */
        DENSE_VECTOR_COMMAND_V2,
        /**
         * Adds custom output naming to the DENSE_VECTOR command: {@code vec = field} names a single generated column, and
         * {@code suffix = "_dv" ON f1, f2} replaces the default {@code _dense_vector} suffix on every listed field. Also covers
         * the warning emitted when an input position holds more than one value, which ships alongside the naming forms.
         */
        DENSE_VECTOR_COMMAND_V3,
        /**
         * Allow mixed numeric types in conditional functions - case, greatest and least
         */
        MIXED_NUMERIC_TYPES_IN_CASE_GREATEST_LEAST,

        /**
         * Lucene query pushdown to StartsWith and EndsWith functions.
         * This capability was created to avoid receiving wrong warnings from old nodes in mixed clusters
         */
        STARTS_WITH_ENDS_WITH_LUCENE_PUSHDOWN,

        /**
         * Full text functions can be scored when being part of a disjunction
         */
        FULL_TEXT_FUNCTIONS_DISJUNCTIONS_SCORE,

        /**
         * Do {@code TO_LOWER} and {@code TO_UPPER} process all field values?
         */
        TO_LOWER_MV,

        /**
         * Does {@code CHUNK} process all field values?
         */
        CHUNK_MV,

        /**
         * Use double parameter markers to represent field or function names.
         */
        DOUBLE_PARAMETER_MARKERS_FOR_IDENTIFIERS,

        /**
         * Non full text functions do not contribute to score
         */
        NON_FULL_TEXT_FUNCTIONS_SCORING,

        /**
         * The {@code _query} API now reports the original types.
         */
        REPORT_ORIGINAL_TYPES,

        /**
         * The metrics command
         */
        @Deprecated
        METRICS_COMMAND(Build.current().isSnapshot()),
        /**
         * Enables automatically grouping by all dimension fields in TS mode queries
         */
        METRICS_GROUP_BY_ALL(),

        /**
         * Support for the {@code exemplars} query setting.
         */
        EXEMPLARS_SETTING_RELEASE,

        /**
         * An exemplars query returns the document of an exemplar in the {@code exemplar_source} column, and no longer in
         * {@code _source}.
         */
        EXEMPLARS_EXEMPLAR_SOURCE_COLUMN,

        /**
         * Are the {@code documents_found} and {@code values_loaded} fields available
         * in the response and profile?
         */
        DOCUMENTS_FOUND_AND_VALUES_LOADED,

        /**
         * Index component selector syntax (my-data-stream-name::failures)
         */
        INDEX_COMPONENT_SELECTORS,

        /**
         * Make numberOfChannels consistent with layout in DefaultLayout by removing duplicated ChannelSet.
         */
        MAKE_NUMBER_OF_CHANNELS_CONSISTENT_WITH_LAYOUT,

        /**
         * Supercedes {@link Cap#MAKE_NUMBER_OF_CHANNELS_CONSISTENT_WITH_LAYOUT}.
         */
        FIX_REPLACE_MISSING_FIELD_WITH_NULL_DUPLICATE_NAME_ID_IN_LAYOUT,

        /**
         * Support for filter in converted null.
         * See <a href="https://github.com/elastic/elasticsearch/issues/125832"> ESQL: Fix `NULL` handling in `IN` clause #125832 </a>
         */
        FILTER_IN_CONVERTED_NULL,

        /**
         * When creating constant null blocks in {@link ValuesSourceReaderOperator}, we also handed off
         * the ownership of that block - but didn't account for the fact that the caller might close it, leading to double releases
         * in some union type queries. C.f. https://github.com/elastic/elasticsearch/issues/125850
         */
        FIX_DOUBLY_RELEASED_NULL_BLOCKS_IN_VALUESOURCEREADER,

        /**
         * Listing queries and getting information on a specific query.
         */
        QUERY_MONITORING,

        /**
         * Getting a query keeps the status of the original failure, so an unknown task returns 404 instead of 500.
         */
        QUERY_MONITORING_GET_PRESERVES_FAILURE_STATUS,

        /**
         * Support for FORK out of snapshot
         */
        FORK_V9,

        /**
         * Support for union types in FORK
         */
        FORK_UNION_TYPES,

        /**
         * Support non-correlated subqueries in the FROM clause.
         */
        SUBQUERY_IN_FROM_COMMAND,

        /**
         * Support non-correlated subqueries in the FROM clause without implicit limit.
         */
        SUBQUERY_IN_FROM_COMMAND_WITHOUT_IMPLICIT_LIMIT,

        /**
         * Append an implicit limit to unbounded sorts in subqueries in the FROM clause.
         */
        SUBQUERY_IN_FROM_COMMAND_APPEND_IMPLICIT_LIMIT_TO_UNBOUNDED_SORT_IN_SUBQUERY,

        /**
         * Prune no-fields in subquery project.
         */
        SUBQUERY_IN_FROM_COMMAND_PRUNE_NO_FIELDS,

        /**
         * Fix for union types when fields have conflicting types between subqueries.
         * https://github.com/elastic/elasticsearch/issues/142499
         */
        SUBQUERY_IN_FROM_COMMAND_UNION_TYPES_CONFLICT_RESOLUTION,

        /**
         * Carry over synthetic convert-function attributes introduced by
         * {@code ResolveUnionTypesInUnionAll} through intermediate {@code Project} nodes (e.g. those
         * produced by {@code RENAME}, {@code KEEP}, or {@code DROP}) sitting above the {@code UnionAll}.
         * Without this, the synthetic {@code $$<field>$converted_to$<type>} attribute referenced by the
         * rewritten convert function would not be visible above the {@code Project}, producing a plan
         * with missing references that fails the optimizer's plan consistency check.
         * https://github.com/elastic/elasticsearch/issues/149509
         */
        SUBQUERY_IN_FROM_COMMAND_CARRY_OVER_SYNTHETIC_CONVERT_ATTRIBUTES,

        /**
         * Fix for the same conversion function applied more than once to the same attribute above a {@code UnionAll}
         * (e.g. twice in one WHERE): {@code ResolveUnionTypesInUnionAll} dedupes the equal conversions into a single
         * pushed-down alias and must replace every equal occurrence with the union output's attribute. Matching
         * occurrences by identity used to leave all but one unreplaced, making the analyzer's Resolution batch loop
         * until the rule execution limit.
         * https://github.com/elastic/elasticsearch-serverless/issues/7693
         */
        SUBQUERY_IN_FROM_COMMAND_REPEATED_CONVERSIONS,

        /**
         * Fix for union types that have counter field renamed, but the data type is inconsistent with union all output.
         */
        SUBQUERY_IN_FROM_COMMAND_UNION_TYPES_IMPLICIT_CASTING_INCONSISTENT_AFTER_RENAME,

        /**
         * Fix for {@code PruneColumns} leaving an inconsistent plan when an {@code INLINE STATS} sits above a {@code UnionAll}
         * (from a subquery in FROM) or a {@code Fork}.
         */
        SUBQUERY_IN_FROM_COMMAND_INLINE_STATS_PRUNING,

        /**
         * Fix for {@code ResolveUnionTypesInUnionAll} incorrectly pushing a type-conversion function into {@code UnionAll} branches
         * when an {@code Aggregate} (STATS) sits between the conversion and the {@code UnionAll}. Grouping keys preserve their
         * identifiers through an aggregation, so the name-and-id match used to collect push-down candidates falsely matched
         * conversions that read aggregate output rather than union branch columns. The synthetic pushed-down reference was then
         * unreachable from the consumer, causing {@code PlanConsistencyChecker} to throw {@code IllegalStateException}.
         */
        SUBQUERY_IN_FROM_COMMAND_FIX_CONVERT_GROUP_KEY,

        /**
         * Fix for a conversion function above a {@code UnionAll} that resolves on a later analyzer pass than an equal one already
         * pushed down into the branches, e.g. because an unmapped field under {@code unmapped_fields} delays its resolution.
         * {@code ResolveUnionTypesInUnionAll} must reuse the existing synthetic {@code $$<field>$converted_to$<type>} union output
         * instead of pushing another same-named alias on every pass, which made the Resolution batch loop until the rule
         * execution limit.
         */
        SUBQUERY_IN_FROM_COMMAND_CONVERSION_RESOLVED_ON_LATER_PASS,

        /**
         * Support nested non-correlated subqueries in the FROM command.
         */
        NESTED_SUBQUERY_IN_FROM_COMMAND,

        /**
         * Planner fix for nested non-correlated subqueries in the FROM command.
         */
        NESTED_SUBQUERY_IN_FROM_COMMAND_PLANNER_FIX,

        /**
         * Support nested non-correlated subqueries, views with Fork and dataset.
         */
        NESTED_SUBQUERY_IN_FROM_COMMAND_WITH_VIEW_FORK_DATASET,

        /**
         * Fix for FORK alignment null-fillers that kept {@code datetime} after {@code ResolveUnionTypesInUnionAll} widened a sibling
         * subquery column to {@code date_nanos}. FORK-only queries are unchanged.
         */
        SUBQUERY_IN_FROM_COMMAND_FORK_NULL_FILL_DATE_NANOS,

        /**
         * A FORK may follow a subquery, a view or a LET named subquery that itself contains a FORK. Each of them is its own FORK
         * scope, so the two FORKs are not consecutive on one pipeline. Two FORKs the user wrote on the same pipeline are still
         * rejected while parsing.
         */
        ALLOW_FORK_ACROSS_SUBQUERY_VIEW_LET_BOUNDARY,

        /**
         * Support IN non-correlated subqueries in WHERE command.
         */
        WHERE_IN_SUBQUERY,

        /**
         * Support IN non-correlated subqueries in WHERE command without View. When a view is referenced by an IN subquery, or there is an
         * IN subquery inside the view definition(especially nested views), it is out of the scope of this capability.
         * Add a new capability, so that integration tests don't run on nodes that only have WHERE_IN_SUBQUERY capability.
         */
        WHERE_IN_SUBQUERY_WITHOUT_VIEW,

        /**
         * Support IN non-correlated subqueries in WHERE command with View. The views can be referenced by IN subqueries, and the view
         * definition can contain IN subqueries.
         */
        WHERE_IN_SUBQUERY_WITH_VIEW,

        /**
         * Fixes a false "Only a single FORK command is supported, but found multiple" error when a FORK appears
         * inside an IN subquery that is itself nested inside another IN subquery containing a FORK. Each subquery
         * is its own query scope, so FORKs in different subquery scopes are independent and must not be counted
         * together.
         */
        FORK_INSIDE_IN_SUBQUERY_FIX,

        /**
         * Support ROW as a source command inside subquery in the from command.
         */
        SUBQUERY_WITH_ROW,

        /**
         * Support TS as a source command inside subquery in the from command.
         */
        SUBQUERY_WITH_TS,

        /**
         * Fixed {@code TranslateTimeSeriesWithout} and {@code TranslateTimeSeriesAggregate} to associate time-series attributes with the
         * correct time-series index when a join presents.
         */
        WHERE_IN_SUBQUERY_WITH_TS,

        /**
         * Fix for {@code PropagateEmptyRelation} not folding away {@code AbstractInSubqueryJoin} nodes when their left side is an empty
         * {@code LocalRelation}. Without the fix, a {@code WHERE false} followed by a {@code WHERE … OR field IN (subquery) AND match(…)}
         * caused the server to hang or error out because the {@code LuceneQueryExpressionEvaluator} found no Lucene shard contexts.
         */
        PROPAGATE_EMPTY_RELATION_PAST_WHERE_IN_SUBQUERY,

        /**
         * Fixed a bug where a FORK or UnionAll preceding a WHERE IN subquery would fail with "Unknown column" because the early-exit tree
         * traversal triggered by FORK skipped the subquery's right child during field-caps resolution.
         */
        WHERE_IN_SUBQUERY_FORK_UNKNOWN_COLUMN_FIX,

        /**
         * FORK / UnionAll no longer treat IN-subquery MarkJoin marks ({@code $$in_subquery_mark$…})
         * as user-visible merge columns. Union-type cast synthetics ({@code $$<field>$converted_to$<type>})
         * stay in the merge output so a conversion above the merge can still reference them.
         * Without this, {@code INLINE STATS} or {@code EVAL} of an unmapped field under
         * {@code unmapped_fields="nullify"} / {@code "load"} leaked the mark into the result schema.
         */
        WHERE_IN_SUBQUERY_FORK_MARK_NOT_IN_OUTPUT,

        /**
         * Support IN subquery inside {@code CASE}, {@code COALESCE}, and {@code IS [NOT] NULL} expressions in the {@code WHERE} command.
         */
        WHERE_IN_SUBQUERY_WITH_CASE_COALESCE_IS_NULL,

        /**
         * Support IN subquery inside {@code CASE}, {@code COALESCE}, and {@code IS [NOT] NULL} expressions in the {@code WHERE} command,
         * even if the {@code CASE}, {@code COALESCE}, and {@code IS [NOT] NULL} expressions are nested inside another expression, where an
         * IN subquery is not directly supported there.
         */
        WHERE_IN_SUBQUERY_WITH_CASE_COALESCE_IS_NULL_DEEPLY_NESTED,

        /**
         * Support IN subquery as a direct operand of the {@code ==} and {@code !=} operators, e.g.
         * {@code WHERE (x IN (FROM sub)) == true}, in the {@code WHERE} and {@code EVAL} commands and in the
         * {@code STATS} / {@code INLINE STATS} per-aggregate {@code WHERE} filters.
         */
        WHERE_IN_SUBQUERY_WITH_EQUALS_NOT_EQUALS,

        /**
         * Union-type conversions are scoped to their own side of an {@code IN} subquery. Before, a cast after an {@code IN} whose
         * subquery ran {@code STATS} failed with "Cannot use field [...] due to ambiguities", and casts after the {@code IN} were
         * loaded by the subquery's index too.
         */
        WHERE_IN_SUBQUERY_UNION_TYPES_SCOPE_FIX,

        /**
         * Support multi-column IN subqueries in WHERE: WHERE (field1, field2) IN (FROM index | KEEP field1, field2).
         */
        WHERE_IN_MULTI_COLUMN_SUBQUERY,

        /**
         * Support non-correlated IN subqueries in the {@code EVAL} command.
         */
        EVAL_IN_SUBQUERY,

        /**
         * EVAL fields overwritten by an IN subquery are appended at the end of the output, matching ordinary EVAL shadowing.
         */
        EVAL_IN_SUBQUERY_OVERWRITE_APPENDED,

        /**
         * Support IN non-correlated subqueries inside the STATS command's per-aggregate WHERE filter, e.g.
         * {@code STATS c = COUNT(*) WHERE id IN (FROM other | KEEP id) BY dept}, including filters that wrap the IN subquery in
         * {@code CASE}, {@code COALESCE}, and {@code IS [NOT] NULL}. INLINE STATS remains unsupported.
         */
        STATS_WHERE_IN_SUBQUERY,

        /**
         * Support IN non-correlated subqueries inside the INLINE STATS command's per-aggregate WHERE filter, e.g.
         * {@code INLINE STATS c = COUNT(*) WHERE id IN (FROM other | KEEP id)}.
         */
        INLINE_STATS_WHERE_IN_SUBQUERY,

        /**
         * Checks that reason about the rows of the main query don't look into the subquery of an {@code IN} or of a {@code JOIN}
         * on a subquery. Without it, a remote index in the subquery makes a later {@code LOOKUP JOIN} remote, {@code MMR} and
         * {@code FUSE} also need a {@code LIMIT} in the subquery, and a {@code LOOKUP JOIN _coordinator:} in the subquery rejects
         * a full-text filter above it.
         */
        SUBQUERY_MAIN_QUERY_CHECKS_SCOPE_FIX,

        /**
         * Support for views in cluster state (and REST API).
         */
        VIEWS_IN_CLUSTER_STATE,

        /**
         * Basic Views with no branching (do not need subqueries or FORK).
         */
        VIEWS_WITH_NO_BRANCHING(VIEWS_IN_CLUSTER_STATE.isEnabled()),
        /**
         * Views crud actions as index actions
         */
        VIEWS_CRUD_AS_INDEX_ACTIONS(VIEWS_WITH_NO_BRANCHING.isEnabled()),
        /**
         * Signals that {@code PUT /_query/view/{name}} is exposed with {@code @ServerlessScope(Scope.PUBLIC)}.
         * Old nodes in a mixed cluster predate this annotation and will not report this capability via
         * {@code /_capabilities}, so any mixed cluster containing such a node correctly returns
         * {@code supported=false}.
         */
        VIEWS_PUT_SERVERLESS_SCOPE(VIEWS_CRUD_AS_INDEX_ACTIONS.isEnabled()),
        /**
         * Views with branching (requires subqueries/FORK).
         */
        VIEWS_WITH_BRANCHING(VIEWS_WITH_NO_BRANCHING.isEnabled() && SUBQUERY_IN_FROM_COMMAND.isEnabled()),
        /**
         * Added telemetry for views
         */
        VIEWS_TELEMETRY,
        /**
         * The caller's query settings stop at view boundaries: {@code unmapped_fields} no longer
         * reaches inside view bodies — an outer reference to a column a view does not surface answers null at the
         * view's output instead of loading from the view's source {@code _source}, and a reference written inside a
         * view body fails resolution as it would without the setting. Wildcards inside a view body no longer match
         * views or datasets, whatever the caller's {@code wildcards_match_views}/{@code wildcards_match_datasets} say.
         */
        SETTINGS_SCOPED_AT_VIEW_BOUNDARIES,
        /**
         * A view definition may itself {@code SET} the settings that are scoped at view boundaries for callers —
         * {@code unmapped_fields} (except {@code LOAD_ALL}), {@code wildcards_match_views} and
         * {@code wildcards_match_datasets} — applied to that view's body alone; a nested view is still governed only
         * by its own definition's {@code SET}.
         */
        SET_IN_VIEW_DEFINITIONS,
        /**
         * A warning when an outer reference is null at a view's output because the loading {@code unmapped_fields}
         * mode of the caller, or of an enclosing view's definition, does not reach inside the view, but would have
         * loaded it there.
         */
        WARN_UNMAPPED_FIELDS_STOPPED_AT_VIEW,
        /**
         * A warning when {@code wildcards_match_views=true} or {@code wildcards_match_datasets=true}, set by the caller
         * or by an enclosing view's definition, does not reach inside a view whose wildcards would have matched more
         * views or datasets with it.
         */
        WARN_WILDCARDS_STOPPED_AT_VIEW,
        /**
         * Fixed a bug where views are incorrectly de-duplicated.
         */
        VIEWS_DEDUPLICATION_BUGFIX,
        /**
         * Fixed a bug where a view and an index alias pointing to the same underlying index were
         * not correctly identified as overlapping, causing field-caps to deduplicate the alias into
         * the concrete index and silently drop one branch of data.
         */
        VIEWS_ALIAS_DEDUPLICATION_BUGFIX,
        /**
         * Fixed false circular view reference errors when multiple sibling views are resolved together.
         * See https://github.com/elastic/elasticsearch/issues/146208
         */
        VIEWS_FALSE_CIRCULAR_REFERENCE_FIX,
        /**
         * Fixed a bug where explicitly including a view and then explicitly excluding it (either by its
         * concrete name or by a wildcard that matches it) alongside another concrete index caused an
         * {@code IndexNotFoundException("no such index [view-name]")} at search-shards time. The view
         * resolver stripped the exclusion token but left the positive view-name literal in the pattern,
         * which then leaked into {@code EsRelation#originalIndices} and reached the data-node
         * search-shards request with options that cannot resolve view names.
         * See https://github.com/elastic/elasticsearch/issues/147863
         */
        VIEWS_EXPLICIT_INCLUDE_EXCLUDE_FIX,
        /**
         * Fixed a bug where a view or subquery over a bare time-series aggregation, such as
         * {@code TS k8s | STATS rate(x) BY tbucket}, dropped the implicit {@code _timeseries} column when it was kept
         * as its own branch, e.g. when the caller sets {@code unmapped_fields}.
         */
        VIEWS_IMPLICIT_TIMESERIES_COLUMN_FIX,
        /**
         * Makes views not visible on remote clusters / linked projects
         */
        VIEWS_NOT_DISCOVERABLE_ON_REMOTES,

        /**
         * Support for the {@code wildcards_match_views} query setting, which lets wildcard
         * patterns in {@code FROM} match registered views.
         */
        VIEWS_MATCH_WILDCARDS,

        /**
         * If {@code METADATA} is requested on a view/subquery that itself doesn't produce the requested
         * fields - null values are injected instead.
         */
        OUTER_METADATA_NULL_INJECTION,

        /**
         * Fixes two related bugs where mixing TS-mode and standard sources caused the optimizer to
         * crash with "optimized incorrectly due to missing references [_tsid, _timeseries]":
         * (1) a view used inside a {@code TS} command now raises a clear verification exception
         * instead of crashing; (2) a {@code TS} relation nested inside a {@code FROM} subquery and
         * combined with standard sources (e.g. {@code FROM (TS k8s), (FROM emp)}) now correctly
         * produces a plain {@code Aggregate} rather than a {@code TimeSeriesAggregate}.
         * See https://github.com/elastic/elasticsearch/issues/153030 and
         * https://github.com/elastic/elasticsearch/issues/149619.
         */
        FIX_TS_MIXED_WITH_NON_TS_SOURCES,

        /**
         * Wildcard patterns in {@code TS} commands silently skip matching views — the relation is
         * returned unchanged so field-caps' {@code _index_mode:time_series} filter excludes them
         * naturally. Concrete view names in {@code TS} patterns are still rejected with a
         * {@code VerificationException}.
         */
        TS_COMMAND_WILDCARDS_SKIP_VIEWS,

        /**
         * Support for the {@code leading_zeros} named parameter.
         */
        TO_IP_LEADING_ZEROS,

        /**
         * Does the usage information for ESQL contain a histogram of {@code took} values?
         */
        USAGE_CONTAINS_TOOK,

        /**
         * Does the usage information for ESQL contain datasource telemetry (storage, query, discovery,
         * parse counters and histograms, plus cluster-state inventory counts)?
         */
        USAGE_CONTAINS_DATASOURCES,

        /**
         * Does the usage information for ESQL contain dense datasource inventory marginals
         * ({@code datasources.config.datasources.by_auth.*}, {@code datasets.by_format.*},
         * {@code by_schema.*}, {@code by_partitioning.*}, {@code by_compression.*})?
         */
        USAGE_CONTAINS_DATASOURCE_INVENTORY_MARGINALS,

        /**
         * Does the usage information for ESQL contain per-format parse-row phone-home keys
         * ({@code datasources.parse.rows.by_format.<format>})?
         */
        USAGE_CONTAINS_DATASOURCE_PARSE_BY_FORMAT,

        /**
         * Does the usage information for ESQL contain datasource/dataset CRUD change counters
         * ({@code datasources.config.datasources.changes.by_op.*} and
         * {@code datasources.config.datasets.changes.by_op.*})?
         */
        USAGE_CONTAINS_DATASOURCE_CONFIG_CHANGES,

        /**
         * Does the usage information for ESQL contain per-component CPU counters for successful
         * external-source queries ({@code datasources.queries.cpu_nanos.execution},
         * {@code .read}, {@code .planning}, {@code .split_discovery}, {@code .total})?
         */
        USAGE_CONTAINS_DATASOURCES_QUERY_CPU,

        /**
         * Does the usage information for ESQL contain per-component CPU counters for external-source queries that failed
         * or were cancelled ({@code datasources.queries.cpu_nanos.by_outcome.failure.*} and
         * {@code datasources.queries.cpu_nanos.by_outcome.cancelled.*}, each with {@code .execution}, {@code .read},
         * {@code .planning}, {@code .split_discovery} and {@code .total})? They are not part of
         * {@code datasources.queries.cpu_nanos.*}, which is the CPU of the queries that succeeded.
         */
        USAGE_CONTAINS_DATASOURCES_QUERY_CPU_BY_OUTCOME,

        /**
         * Support loading of ip fields if they are not indexed.
         */
        LOADING_NON_INDEXED_IP_FIELDS,

        /**
         * During resolution (pre-analysis) we have to consider that joins or enriches can override EVALuated values
         * https://github.com/elastic/elasticsearch/issues/126419
         */
        FIX_JOIN_MASKING_EVAL,

        /**
         * Support for keeping `DROP` attributes when resolving field names.
         * see <a href="https://github.com/elastic/elasticsearch/issues/126418"> ES|QL: no matches for pattern #126418 </a>
         */
        DROP_AGAIN_WITH_WILDCARD_AFTER_EVAL,

        /**
         * Correctly ask for all fields from lookup indices even when there is e.g. a {@code DROP *field} after.
         * See <a href="https://github.com/elastic/elasticsearch/issues/129561">
         *     ES|QL: missing columns for wildcard drop after lookup join  #129561</a>
         */
        DROP_WITH_WILDCARD_AFTER_LOOKUP_JOIN,

        /**
         * score function
         */
        SCORE_FUNCTION,

        /**
         * Support for the SAMPLE command
         */
        SAMPLE_V3,

        /**
         * The {@code _query} API now gives a cast recommendation if multiple types are found in certain instances.
         */
        SUGGESTED_CAST,

        /**
         * Support for {@code TO_COUNTER} function and the {@code ::counter} cast operator, which converts
         * {@code long}, {@code integer}, and {@code double} values to their counter-typed equivalents.
         */
        TO_COUNTER,

        /**
         * Support for {@code TO_GAUGE} function and the {@code ::gauge} cast operator, which converts
         * {@code counter_long}, {@code counter_integer}, and {@code counter_double} values to their
         * plain numeric (gauge) equivalents.
         */
        TO_GAUGE,

        /**
         * Guards a bug fix matching {@code TO_LOWER(f) == ""}.
         */
        TO_LOWER_EMPTY_STRING,

        /**
         * Support for INCREASE, DELTA timeseries aggregations.
         */
        INCREASE,
        DELTA_TS_AGG,

        /**
         * Fix {@code delta} and {@code idelta} with a window shorter than the time bucket. Previously, the optimizer
         * could replace the {@code Bucket} child of {@code WindowFilter} with an {@code Attribute}, causing a
         * {@code ClassCastException} in {@code toEvaluator()}. The fix removes {@code bucket} from the children list
         * so it is invisible to optimizer rewrites.
         */
        FIX_WINDOW_FILTER_BUCKET_CHILD,

        CLAMP_FUNCTIONS,

        /**
         * Resolve groupings before resolving references to groupings in the aggregations.
         */
        RESOLVE_GROUPINGS_BEFORE_RESOLVING_REFERENCES_TO_GROUPINGS_IN_AGGREGATIONS,

        /**
         * Support for the SAMPLE aggregation function
         */
        AGG_SAMPLE,

        /**
         * Full text functions in STATS
         */
        FULL_TEXT_FUNCTIONS_IN_STATS_WHERE,

        /**
         * During resolution (pre-analysis) we have to consider that joins can override regex extracted values
         * see <a href="https://github.com/elastic/elasticsearch/issues/127467"> ES|QL: pruning of JOINs leads to missing fields #127467 </a>
         */
        FIX_JOIN_MASKING_REGEX_EXTRACT,

        /**
         * Allow the merging of the children to use {@code Aliase}s, instead of just {@code ReferenceAttribute}s.
         */
        FIX_JOIN_OUTPUT_MERGING,

        /**
         * Avid GROK and DISSECT attributes being removed when resolving fields.
         * see <a href="https://github.com/elastic/elasticsearch/issues/127468"> ES|QL: Grok only supports KEYWORD or TEXT values, found expression [type] type [INTEGER] #127468 </a>
         */
        KEEP_REGEX_EXTRACT_ATTRIBUTES,

        /**
         * The {@code ROUND_TO} function.
         */
        ROUND_TO,

        /**
         * Support for the {@code COPY_SIGN} function.
         */
        COPY_SIGN,

        /**
         * Allow lookup join on mixed numeric fields, among byte, short, int, long, half_float, scaled_float, float and double.
         */
        LOOKUP_JOIN_ON_MIXED_NUMERIC_FIELDS,

        /**
         * {@link LuceneQueryEvaluator} rewrites the query before executing it in Lucene. This
         * provides support for KQL in a STATS ... BY command that uses a KQL query for filter, for example.
         */
        LUCENE_QUERY_EVALUATOR_QUERY_REWRITE,

        /**
         * Support parameters for LIMIT command.
         */
        PARAMETER_FOR_LIMIT,

        /**
         * Changed and normalized the LIMIT error message.
         */
        NORMALIZED_LIMIT_ERROR_MESSAGE,

        /**
         * Dense vector field type support
         */
        DENSE_VECTOR_FIELD_TYPE_RELEASED,

        /**
         * Enable support for index aliases in lookup joins
         */
        ENABLE_LOOKUP_JOIN_ON_ALIASES,

        /**
         * Lookup error messages were updated to make them a bit easier to understand.
         */
        UPDATE_LOOKUP_JOIN_ERROR_MESSAGES,

        /**
         * Allows RLIKE to correctly handle the "empty language" flag, `#`.
         */
        RLIKE_WITH_EMPTY_LANGUAGE_PATTERN,

        /**
         * Enable support for cross-cluster lookup joins.
         */
        ENABLE_LOOKUP_JOIN_ON_REMOTE,

        /**
         * Fix the planning of {@code | ENRICH _remote:policy} when there's a preceding {@code | LOOKUP JOIN},
         * see <a href="https://github.com/elastic/elasticsearch/issues/129372">java.lang.ClassCastException when combining LOOKUP JOIN and remote ENRICH</a>
         */
        REMOTE_ENRICH_AFTER_LOOKUP_JOIN,

        /**
         * MATCH PHRASE function
         */
        MATCH_PHRASE_FUNCTION,

        /**
         * Support knn function
         */
        KNN_FUNCTION_V5,

        /**
         * Support for the {@code TEXT_EMBEDDING} function for generating dense vector embeddings.
         */
        TEXT_EMBEDDING_FUNCTION,

        /**
         * Support for the LIKE operator with a list of wildcards.
         */
        LIKE_WITH_LIST_OF_PATTERNS,

        LIKE_LIST_ON_INDEX_FIELDS,

        /**
         * Support parameters for SAMPLE command.
         */
        PARAMETER_FOR_SAMPLE,

        /**
         * From now, Literal only accepts strings as BytesRefs.
         * No java.lang.String anymore.
         *
         * https://github.com/elastic/elasticsearch/issues/129322
         */
        NO_PLAIN_STRINGS_IN_LITERALS,

        /**
         * Support for the mv_expand target attribute should be retained in its original position.
         * see <a href="https://github.com/elastic/elasticsearch/issues/129000"> ES|QL: inconsistent column order #129000 </a>
         */
        FIX_MV_EXPAND_INCONSISTENT_COLUMN_ORDER,

        /**
         * Support for the SET command.
         */
        SET_COMMAND,

        /**
         * Support timezones in DATE_TRUNC and dependent functions.
         */
        DATE_TRUNC_TIMEZONE_SUPPORT,

        /**
         * Support timezones in DATE_DIFF.
         */
        DATE_DIFF_TIMEZONE_SUPPORT,

        /**
         * Support timezones in KQL and QSTR.
         */
        KQL_QSTR_TIMEZONE_SUPPORT,

        /**
         * Support timezones in the conversion utils and functions, like TO_STRING.
         */
        TYPE_CONVERSION_TIMEZONE_SUPPORT,

        /**
         * Support timezones in DATE_FORMAT and DATE_PARSE.
         */
        DATE_FORMAT_DATE_PARSE_TIMEZONE_SUPPORT,

        /**
         * Support timezones in + and - operators.
         */
        ADD_SUB_OPERATOR_TIMEZONE_SUPPORT,

        /**
         * (Re)Added EXPLAIN command
         */
        EXPLAIN(Build.current().isSnapshot()),
        /**
         * EXPLAIN command with remote plans (5 columns: cluster, node, role, type, plan)
         */
        EXPLAIN_WITH_REMOTE_PLANS(Build.current().isSnapshot()),
        /**
         * EXPLAIN command with the JSON form of each plan (6 columns: cluster, node, role, type, plan, plan_json).
         * Older nodes return the five columns of {@link #EXPLAIN_WITH_REMOTE_PLANS}.
         */
        EXPLAIN_WITH_JSON_PLANS(Build.current().isSnapshot()),
        /**
         * Support for the RLIKE operator with a list of regexes.
         */
        RLIKE_WITH_LIST_OF_PATTERNS,

        /**
         * FUSE command
         */
        FUSE_V6,

        /**
         * Support improved behavior for LIKE operator when used with index fields.
         */
        LIKE_ON_INDEX_FIELDS,

        /**
         * Forbid usage of brackets in unquoted index and enrich policy names
         * https://github.com/elastic/elasticsearch/issues/130378
         */
        NO_BRACKETS_IN_UNQUOTED_INDEX_NAMES,

        /**
         * Cosine vector similarity function
         */
        COSINE_VECTOR_SIMILARITY_FUNCTION,

        /**
         * Fixed some profile serialization issues
         */
        FIXED_PROFILE_SERIALIZATION,

        /**
         * Support for lookup join on multiple fields.
         */
        LOOKUP_JOIN_ON_MULTIPLE_FIELDS,
        /**
         * Dot product vector similarity function
         */
        DOT_PRODUCT_VECTOR_SIMILARITY_FUNCTION,

        /**
         * l1 norm vector similarity function
         */
        L1_NORM_VECTOR_SIMILARITY_FUNCTION,

        /**
         * l2 norm vector similarity function
         */
        L2_NORM_VECTOR_SIMILARITY_FUNCTION,

        /**
         * Support for the options field of CATEGORIZE.
         */
        CATEGORIZE_OPTIONS,

        /**
         * Decay function for custom scoring.
         */
        DECAY_FUNCTION,

        /**
         * Fix conversions for parameters for {@code DECAY}.
         */
        DECAY_FUNCTION_PARAMETER_CONVERSION,

        /**
         * Support DECAY with unsigned_long parameters for {@code DECAY}.
         */
        DECAY_FUNCTION_UNSIGNED_LONG,

        /**
         * Fix latitude/longitude ordering of the in geo-point {@code DECAY}.
         * Previously the origin was serialized as "lon,lat" before being parsed by
         * {@code GeoUtils.parseGeoPoint}, which expects "lat,lon", effectively swapping the
         * origin's coordinates and producing incorrect distances whenever {@code lat != lon}.
         */
        DECAY_GEO_POINT_ORIGIN_LAT_LON_FIX,

        /**
         * Support correct counting of skipped shards.
         */
        CORRECT_SKIPPED_SHARDS_COUNT,

        /*
         * Support for calculating the scalar vector magnitude.
         */
        MAGNITUDE_SCALAR_VECTOR_FUNCTION(Build.current().isSnapshot()),

        /**
         * Byte elements dense vector field type support.
         */
        DENSE_VECTOR_FIELD_TYPE_BYTE_ELEMENTS,

        /**
         * Bit elements dense vector field type support.
         */
        DENSE_VECTOR_FIELD_TYPE_BIT_ELEMENTS,

        /**
         * Support directIO rescoring and `bfloat16` for `bbq_hnsw` and `bbq_disk`, and `bfloat16` for `hnsw` ans `bbq_flat` index types.
         */
        GENERIC_VECTOR_FORMAT,

        /**
         * Support null elements on vector similarity functions
         */
        VECTOR_SIMILARITY_FUNCTIONS_SUPPORT_NULL,

        /**
         * Support for vector Hamming distance.
         */
        HAMMING_VECTOR_SIMILARITY_FUNCTION,

        /**
         * Support for tbucket function
         */
        TBUCKET,

        /**
         * Support for tstep function
         */
        TSTEP(Build.current().isSnapshot()),

        /**
         * Support for tstep explicit bounds variant: TSTEP(step, from, to)
         */
        TSTEP_EXPLICIT_BOUNDS(TSTEP.isEnabled()),

        /**
         * Support for tstep bucket count variant: TSTEP(count, from, to)
         */
        TSTEP_BUCKET_COUNT(TSTEP.isEnabled()),

        /**
         * Support lower-open upper-closed boundaries (*;*] in addition to lower-closed upper-open [*;*)
         */
        FIX_TSTEP_BUCKET_ROUNDING(TSTEP.isEnabled()),

        /**
         * Fix windowed over-time/rate aggregations whose window is smaller than the time bucket when the bucket is
         * end-labeled (right-closed), as produced by {@code TSTEP} and PromQL range queries. Previously such queries
         * returned empty results because the per-sample window filter looked one bucket past the correct boundary.
         */
        FIX_TSTEP_WINDOW_FILTER_ROUNDING(TSTEP.isEnabled()),

        /**
         * Allow qualifiers in attribute names.
         */
        NAME_QUALIFIERS(Build.current().isSnapshot()),

        /**
         * URL encoding function.
         */
        URL_ENCODE(),

        /**
         * URL component encoding function.
         */
        URL_ENCODE_COMPONENT(),

        /**
         * URL decoding function.
         */
        URL_DECODE(),

        /**
         * Allow lookup join on boolean expressions
         */
        LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION,
        /**
         * Lookup join with Full Text Function or other Lucene Pushable condition
         * to be applied to the lookup index used
         */
        LOOKUP_JOIN_WITH_FULL_TEXT_FUNCTION,
        /**
         * Bugfix for lookup join with Full Text Function
         */
        LOOKUP_JOIN_WITH_FULL_TEXT_FUNCTION_BUGFIX,
        /**
         * FORK with remote indices
         */
        ENABLE_FORK_FOR_REMOTE_INDICES_V2,

        /**
         * Bugfix for STATS {{expression}} WHERE {{condition}} when the
         * expression is replaced by something else on planning
         * e.g. STATS SUM(1) WHERE x==3 is replaced by
         *      STATS MV_SUM(const)*COUNT(*) WHERE x == 3.
         */
        STATS_WITH_FILTERED_SURROGATE_FIXED,

        /**
         * TO_DENSE_VECTOR function.
         */
        TO_DENSE_VECTOR_FUNCTION,

        /**
         * COALESCE function support for dense_vector type.
         */
        COALESCE_DENSE_VECTOR,

        /**
         * Multivalued query parameters
         */
        QUERY_PARAMS_MULTI_VALUES(),

        FIX_PERCENTILE_PRECISION(),

        /** INLINE STATS supports remote indices */
        INLINE_STATS_SUPPORTS_REMOTE(INLINESTATS_V11.enabled),

        INLINE_STATS_WITH_UNION_TYPES_IN_STUB_RELATION(INLINE_STATS.enabled),

        /**
         * Support TS command in non-snapshot builds
         */
        TS_COMMAND_V0(),

        /**
         * Custom error for renamed timestamp
         */
        TS_RENAME_TIMESTAMP_ERROR_MESSAGE,
        /**
         * Add support for counter doubles, ints, and longs in first_ and last_over_time
         */
        FIRST_LAST_OVER_TIME_COUNTER_SUPPORT,

        FIX_ALIAS_ID_WHEN_DROP_ALL_AGGREGATES,

        /**
         * Percentile over time and other ts-aggregations
         */
        PERCENTILE_OVER_TIME,
        VARIANCE_STDDEV_OVER_TIME,
        TS_LINREG_DERIVATIVE,
        TS_RATE_DATENANOS,
        TS_RATE_DATENANOS_2,
        TS_DERIV_DATENANOS,

        /**
         * Rate and increase calculations use interpolation at the boundaries between time buckets
         */
        RATE_WITH_INTERPOLATION,
        RATE_WITH_INTERPOLATION_V2,
        /**
         * V3 fixes a bug on how we handle single-value time buckets for INCREASE with the sole value falling onto the bucket boundary.
         */
        RATE_WITH_INTERPOLATION_V3,
        /**
         * Rate and increase interpolate across empty time buckets within a bounded lookback.
         */
        RATE_WITH_INTERPOLATION_V4,

        /**
         * INLINE STATS fix incorrect prunning of null filtering
         * https://github.com/elastic/elasticsearch/pull/135011
         */
        INLINE_STATS_FIX_PRUNING_NULL_FILTER(INLINESTATS_V11.enabled),

        INLINE_STATS_FIX_OPTIMIZED_AS_LOCAL_RELATION(INLINESTATS_V11.enabled),

        DENSE_VECTOR_AGG_METRIC_DOUBLE_IF_FNS,

        DENSE_VECTOR_AGG_METRIC_DOUBLE_IF_VERSION,

        /**
         * FUSE L2_NORM score normalization support
         */
        FUSE_L2_NORM(Build.current().isSnapshot()),

        /**
         * Support for requesting the "_tsid" metadata field.
         */
        METADATA_TSID_FIELD,

        /**
         * Permit the data type of a field changing from TEXT to KEYWORD
         * when being grouped on in aggregations on the TS command.
         */
        TS_PERMIT_TEXT_BECOMING_KEYWORD_WHEN_GROUPED_ON,

        /**
         * Fix for a bug where if you queried multiple TS indices with a field
         * mapped to different types, the original types/suggested cast sections
         * of the return result would be empty.
         */
        TS_ORIGINAL_TYPES_BUG_FIXED,

        /**
         * Fix management of plans with no columns
         * https://github.com/elastic/elasticsearch/issues/120272
         */
        FIX_NO_COLUMNS,

        /**
         * Fix LimitOperator truncation with zero columns
         * https://github.com/elastic/elasticsearch/issues/142473
         */
        FIX_LIMIT_TRUNCATION_WITH_ZERO_COLUMNS,

        /**
         * Support for dots in FUSE attributes
         */
        DOTS_IN_FUSE,

        /**
         * Support for the DATE_RANGE field type, RANGE_WITHIN, TO_DATE_RANGE(string), RANGE_MIN, RANGE_MAX.
         * TO_DATE_RANGE(string) honors the query timezone (Configuration); malformed input produces a
         * warning + null. RANGE_MIN/MAX/WITHIN/INTERSECTS return {@code null} when any argument is
         * multi-valued (consistent with ES|QL null-for-MV semantics). The Lucene pushdown uses
         * {@code RECHECK} so the row-level evaluator rechecks each candidate and returns {@code null}
         * for multi-valued positions, which {@code FilterOperator} treats as {@code false}.
         */
        DATE_RANGE_FIELD_TYPE_V6,

        /**
         * Tech preview support for the DOUBLE_RANGE field type.
         */
        DOUBLE_RANGE_TECH_PREVIEW,

        /**
         * Network direction function.
         */
        NETWORK_DIRECTION(Build.current().isSnapshot()),

        /**
         * Support for the literal {@code m} suffix as an alias for {@code minute} in temporal amounts.
        */
        TEMPORAL_AMOUNT_M,

        /**
         * Pack dimension values in TS command
         */
        PACK_DIMENSIONS_IN_TS,

        PACK_DOUBLE_FLOAT_DIMENSIONS,

        /**
         * Support for exponential_histogram fields in the state of when it first was released into tech preview.
         */
        EXPONENTIAL_HISTOGRAM_TECH_PREVIEW,

        /**
         * Support for the T-Digest elasticsearch field mapper and ES|QL type when they were released into tech preview.
         */
        TDIGEST_TECH_PREVIEW,

        /**
         * Adds the ability for the {@link org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case}
         * to return values of type TDIGEST, type HISTOGRAM, and type AGGREGATE_METRIC_DOUBLE.
         */
        CASE_SUPPORT_FOR_SUMMARY_FIELDS,

        /**
         * Histogram field integration
         */
        HISTOGRAM_RELEASE_VERSION,

        /**
         * Support for running the Count aggregation on t-digest and exponential histogram types
         */
        COUNT_OF_HISTOGRAM_TYPES,
        /**
         * Fix for <a href="https://github.com/elastic/elasticsearch/issues/140670">140670</a>,
         * this allows for type conversion functions with no further computation to be
         * evaluated inside default wrapping _over_time functions.
         */
        ALLOW_CASTING_IN_DEFAULT_TS_AGGS,
        /**
         * Create new block when filtering OrdinalBytesRefBlock
         */
        FIX_FILTER_ORDINALS,

        /**
         * "time_zone" parameter in request body and in {@code SET time_zone="x"}.
         * <p>
         *     Originally `GLOBAL_TIMEZONE_PARAMETER`, but changed to "_WITH_OUTPUT" so tests don't fail after formatting the _query output.
         * </p>
         */
        GLOBAL_TIMEZONE_PARAMETER_WITH_OUTPUT(Build.current().isSnapshot()),

        /**
         * Top-level {@code settings} object on the {@code _query} request body, mirroring in-query SET keys.
         */
        QUERY_SETTINGS_REQUEST_BODY,

        /**
         * Optional options argument for DATE_PARSE
         */
        DATE_PARSE_OPTIONS,

        /**
         * Allow multiple patterns for GROK command
         */
        GROK_MULTI_PATTERN,

        /**
         * Fix pruning of columns when shadowed in INLINE STATS
         */
        INLINE_STATS_PRUNE_COLUMN_FIX(INLINESTATS.enabled),

        /**
         * Fix double release in inline stats when LocalRelation is reused
         */
        INLINE_STATS_DOUBLE_RELEASE_FIX(INLINESTATS_V11.enabled),

        /**
         * Support for pushing down EVAL with SCORE
         * https://github.com/elastic/elasticsearch/issues/133462
         */
        PUSHING_DOWN_EVAL_WITH_SCORE,

        /**
         * Fix for ClassCastException in STATS
         * https://github.com/elastic/elasticsearch/issues/133992
         * https://github.com/elastic/elasticsearch/issues/136598
         */
        FIX_STATS_CLASSCAST_EXCEPTION,

        /**
         * Fix attribute equality to respect the name id of the attribute.
         */
        ATTRIBUTE_EQUALS_RESPECTS_NAME_ID,

        /**
         * Fix for lookup join filter pushdown not using semantic equality.
         * This prevents duplicate filters from being pushed down when they are semantically equivalent, causing an infinite loop where
         * BooleanSimplification will simplify the original and duplicate filters, so they'll be pushed down again...
         */
        LOOKUP_JOIN_SEMANTIC_FILTER_DEDUP,

        /**
         * Warning when SORT is followed by LOOKUP JOIN which does not preserve order.
         */
        LOOKUP_JOIN_SORT_WARNING,

        /**
         * Temporarily forbid the use of an explicit or implicit LIMIT before INLINE STATS.
         */
        FORBID_LIMIT_BEFORE_INLINE_STATS(INLINE_STATS.enabled),

        /**
         * Catch-and-rethrow determinization complexity errors as 400s rather than 500s
         */
        HANDLE_DETERMINIZATION_COMPLEXITY,

        /**
         * https://github.com/elastic/elasticsearch/issues/136851
         */
        INLINE_STATS_WITH_NO_COLUMNS(INLINE_STATS.enabled),

        FIX_MV_CONSTANT_EQUALS_FIELD,

        /**
         * Support for base conversion in TO_LONG and TO_INTEGER
         */
        BASE_CONVERSION,

        /**
         * {@link org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceAliasingEvalWithProject} did not fully account for shadowing.
         * https://github.com/elastic/elasticsearch/issues/137019.
         */
        FIX_REPLACE_ALIASING_EVAL_WITH_PROJECT_SHADOWING,

        /**
         * Chunk function.
         */
        CHUNK_FUNCTION_V2(),

        /**
         * Support for vector similarity functions pushdown
         */
        VECTOR_SIMILARITY_FUNCTIONS_PUSHDOWN,

        FIX_MV_CONSTANT_COMPARISON_FIELD,

        FULL_TEXT_FUNCTIONS_ACCEPT_NULL_FIELD,

        /**
         * Make FIRST agg work with null and multi-value fields.
         */
        FIRST_AGG_WITH_NULL_AND_MV_SUPPORT,

        /**
         * Make LAST agg work with null and multi-value fields.
         */
        LAST_AGG_WITH_NULL_AND_MV_SUPPORT,

        /**
         * Allow FIRST/LAST aggs to accept DATE/DATE_NANOS in the search field
         * https://github.com/elastic/elasticsearch/issues/142137
         */
        FIRST_LAST_AGG_WITH_DATES,

        /**
         * Allow ST_EXTENT_AGG to gracefully handle missing spatial shapes
         */
        ST_EXTENT_AGG_NULL_SUPPORT,

        /**
         * Support grouping window in time-series for example: rate(counter, "1m") or avg_over_time(field, "5m")
         */
        TIME_SERIES_WINDOW_V1,

        /**
         * Supporting grouping window in time-series where the window is smaller than the time bucket
         */
        TIME_SERIES_WINDOW_SMALLER_THAN_BUCKET,

        /**
         * TS window functions use backward window semantics only.
         */
        FIX_TIME_SERIES_WINDOW_BACKWARD,

        /**
         * Disable ReplaceFieldWithConstantOrNull rule for time-series aggregation
         */
        DISABLE_REPLACE_NULL_RULE_FOR_TIME_SERIES,

        /**
         * Window filters use the rounded bucket label's floor and ceiling when filtering windows
         * smaller than a {@code TSTEP} bucket. Also covers {@code rate()}/{@code increase()} now
         * extrapolating over the window's own range instead of the outer time bucket's range when
         * the window is smaller than the bucket, fixing values that were inflated by the ratio of
         * bucket size to window size.
         */
        FIX_ESQL_SMALL_WINDOWS,

        /**
         * PromQL uses TSTEP instead of TBUCKET, with corrected open-ended range query bounds.
         */
        FIX_PROMQL_TIME_BUCKET_V2(FIX_TIME_SERIES_WINDOW_BACKWARD.isEnabled()),

        /**
         * On a {@code date_nanos} {@code @timestamp} index, PromQL evaluates in the millisecond domain: the
         * {@code @timestamp} is normalized to {@code datetime} (epoch-millis) up front, so the time buckets, the
         * windowing, and the built-in {@code step} column all behave exactly as on a plain {@code date} index. In
         * particular the {@code step} column is always {@code datetime} regardless of the index resolution; without
         * this, a {@code date_nanos} index produced a {@code date_nanos} {@code step} column that tripped the
         * post-optimization output verifier.
         */
        FIX_PROMQL_DATE_NANOS_STEP(FIX_PROMQL_TIME_BUCKET_V2.isEnabled()),

        /**
         * PromQL {@code round(v, to_nearest)} uses the Prometheus formula, fixing wrong rounding
         * and floating point junk from dividing by small {@code to_nearest} values.
         */
        FIX_PROMQL_ROUND_TO_NEAREST,

        /**
         * Extended time-bucket fix covering scalar float-division step-timestamp alignment.
         * Disabled until the serverless-side fix for the one-hour timestamp offset is deployed.
         * https://github.com/elastic/elasticsearch-serverless/issues/6817
         */
        FIX_PROMQL_TIME_BUCKET_V3(false),

        /**
         * Support like/rlike parameters https://github.com/elastic/elasticsearch/issues/131356
         */
        LIKE_PARAMETER_SUPPORT,

        /**
         * Support constant expressions on the RHS of LIKE/RLIKE, e.g. {@code WHERE x LIKE CONCAT("prefix", "*")}.
         * https://github.com/elastic/elasticsearch/issues/147671
         */
        LIKE_RLIKE_CONSTANT_EXPRESSION,

        /**
         * PromQL support in ESQL, in the state it was when first available in non-snapshot builds.
         */
        PROMQL_COMMAND_V0,

        /**
         * Bundle flag for PromQL math functions.
         */
        PROMQL_MATH_V0,

        /**
         * Support for the ACOSH function.
         */
        ACOSH_FUNCTION,

        /**
         * Support for the ASINH function.
         */
        ASINH_FUNCTION,

        /**
         * Support for the ATANH function.
         */
        ATANH_FUNCTION,

        /**
         * Initial support for simple binary comparisons in PromQL.
         * Only top-level comparisons are supported where the right-hand side is a scalar.
         */
        PROMQL_BINARY_COMPARISON_V0,

        /**
         * Support for PromQL group modifiers.
         */
        PROMQL_VECTOR_MATCHING_V0,

        /**
         * Support for PromQL time() function.
         */
        PROMQL_TIME,

        /**
         * Support for PromQL instant queries.
         */
        PROMQL_INSTANT_QUERY,

        /**
         * Support for the {@code DATE_UNIT_COUNT} function.
         */
        ESQL_DATE_UNIT_COUNT_FN,

        /**
         * Support for deriving PromQL time buckets from [start, end, buckets] when [step] is omitted.
         */
        PROMQL_BUCKETS_PARAMETER,

        /**
         * Queries for unmapped fields return no data instead of an error.
         * Also filters out nulls from results.
         */
        PROMQL_UNMAPPED_FIELDS_FILTER_NULLS,

        /**
         * Support for nested across-series aggregates in PromQL.
         * E.g., avg(sum by (cluster) (rate(foo[5m])))
         */
        PROMQL_NESTED_AGGREGATES(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Support post-processing STATS commands after PROMQL source commands.
         */
        PROMQL_POST_PROCESSING_STATS,

        /**
         * PromQL scalar() function support.
         */
        PROMQL_SCALAR,

        /**
         * Support implicit conversion from an instant selector to a range selector for range-vector functions.
         * For example, `rate(metric)` is interpreted as `rate(metric[step])`.
         */
        PROMQL_IMPLICIT_RANGE_SELECTOR,

        /**
         * PromQL functions accept any numeric range vector. ES|QL translates mismatched counter/gauge
         * types with implicit {@code to_counter()} or {@code to_gauge()} wraps based on each function's
         * {@link org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionDefinition.CounterSupport}.
         */
        PROMQL_IMPLICIT_TYPE_COERCION,

        /**
         * Support for PromQL {@code without} grouping.
         */
        PROMQL_WITHOUT_GROUPING,

        /**
         * Corrected output shape for PromQL {@code without}: a {@code without} over a concrete-output child (e.g.
         * {@code sum without(pod) (sum by(cluster,region,pod) (...))}) projects the child's concrete grouping columns
         * minus the excluded labels, rather than the opaque {@code _timeseries} column. Gates the affected csv-spec
         * tests so mixed-version clusters skip them on older nodes that still emit {@code _timeseries}.
         */
        FIX_PROMQL_WITHOUT_OUTPUT,

        /**
         * PromQL label matchers that accept the empty string (e.g. {@code {label=""}} or {@code {label!="foo"}})
         * also match time series where the label is absent ({@code NULL}), per PromQL spec.
         */
        PROMQL_ABSENT_LABEL_MATCHING,

        /**
         * Support for the PromQL {@code offset} modifier, implemented as a constant time shift of the evaluation
         * timestamp. Heterogeneous offsets within a single source-backed binary operator remain unsupported.
         */
        PROMQL_OFFSET_MODIFIER(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * PromQL offset modifiers accept either sign and bind to their selector before binary operators.
         * Gates regression specs on older nodes that do not implement this parsing behavior.
         */
        FIX_PROMQL_OFFSET_PRECEDENCE(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Gates the tests of PromQL plans that read and rewrite labels in {@code _timeseries} with the label container functions.
         * Follows {@link PromqlCommand#TIMESERIES_METADATA_FUNCTIONS_FEATURE_FLAG}, which the translation checks.
         */
        PROMQL_TIMESERIES_METADATA_FUNCTIONS(PromqlCommand.TIMESERIES_METADATA_FUNCTIONS_FEATURE_FLAG),

        /**
         * Support for the {@code TS_COLLAPSE} pipe command, which collapses PromQL results
         * into one multi-valued row per series.
         */
        TS_COLLAPSE,

        /**
         * Support for `WITHOUT` grouping function
         * that excludes specific dimensions from time-series grouping.
         */
        ESQL_WITHOUT_GROUPING,

        /**
         * The {@code WITHOUT(...)} grouping column is named {@code _timeseries} from resolution onward, so a
         * {@code FROM idx, (TS ... BY WITHOUT(...))} union surfaces it as {@code _timeseries} — the same name a lone
         * TS query shows — instead of the parser's sourceText name, which changed mid-plan when the grouping was
         * lowered and failed the post-optimization merge consistency check. A user alias ({@code BY dims = WITHOUT(...)})
         * is now kept as the output name, and {@code WITHOUT(unmapped)} works under {@code unmapped_fields="nullify"}.
         * Gates the affected csv-spec tests so mixed-version clusters skip them on older nodes.
         */
        TS_WITHOUT_GROUPING_NAMED_AT_RESOLUTION,

        /**
         * KNN function adds support for k and visit_percentage options
         */
        KNN_FUNCTION_OPTIONS_K_VISIT_PERCENTAGE,

        /**
         * Support for pushing down MV_EXPAND past PROJECT with complex queries.
         */
        PUSH_DOWN_MV_EXPAND_PAST_PROJECT,

        /**
         * Enables automatically grouping by all dimension fields in TS mode queries and outputs the _timeseries column
         * with all the dimensions.
         */
        METRICS_GROUP_BY_ALL_WITH_TS_DIMENSIONS,

        /**
         * Fix for circular reference in alias chains during PushDownEnrich and aggregate deduplication.
         * Prevents "Potential cycle detected" errors when aliases reference each other.
         * https://github.com/elastic/elasticsearch/issues/138346
         */
        FIX_ENRICH_ALIAS_CYCLE_IN_DEDUPLICATE_AGGS,

        /**
         * Returns the top snippets for given text content and associated query.
         */
        TOP_SNIPPETS_FUNCTION,

        /**
         * A fix allowing the {@code TOP_SNIPPETS} function to process string config
         * parameters like the other functions.
         */
        TOP_SNIPPETS_FUNCTION_STRING_CONFIG,

        /**
         * Does {@code TOP_SNIPPETS} process all field values?
         */
        TOP_SNIPPETS_MV,

        /**
         * Fix for multi-value constant propagation after GROUP BY.
         * When a multi-value constant (e.g., [1, 2]) is used as GROUP BY key, the aggregation explodes
         * it into single values. Propagating the original multi-value literal after the Aggregate would
         * incorrectly treat the field as still being multi-valued.
         * https://github.com/elastic/elasticsearch/issues/135926
         */
        FIX_STATS_MV_CONSTANT_FOLD,

        /**
         * https://github.com/elastic/elasticsearch/issues/138283
         */
        FIX_INLINE_STATS_INCORRECT_PRUNNING(INLINE_STATS.enabled),

        /**
         * {@link ReplaceStatsFilteredOrNullAggWithEval} replaced a stats
         * with false filter with null with {@link org.elasticsearch.xpack.esql.expression.function.aggregate.Present} or
         * {@link org.elasticsearch.xpack.esql.expression.function.aggregate.Absent}
         */
        FIX_PRESENT_AND_ABSENT_ON_STATS_WITH_FALSE_FILTER,

        /**
         * Enables late materialization on node reduce. See also QueryPragmas.NODE_LEVEL_REDUCTION
         */
        ENABLE_REDUCE_NODE_LATE_MATERIALIZATION,

        /**
         * Fix stale row-stride reader state when a conditional block loader uses column-at-a-time loading after row-stride loading
         * across segments.
         */
        FIX_VALUES_READER_STALE_ROW_STRIDE_READER,

        /**
         * {@link ReplaceStatsFilteredOrNullAggWithEval} now replaces an
         * {@link org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction} with null value with an
         * {@link org.elasticsearch.xpack.esql.plan.logical.Eval}.
         * https://github.com/elastic/elasticsearch/issues/137544
         */
        FIX_AGG_ON_NULL_BY_REPLACING_WITH_EVAL,

        /**
         * Makes SUM(long) agg return null+warning instead of a 500 overflow.
         */
        FIX_SUM_AGG_LONG_OVERFLOW,

        /**
         * AVG(long) casts the field to double up-front in its surrogate, so the intermediate sum
         * can no longer overflow.
         * https://github.com/elastic/elasticsearch/issues/99575
         */
        FIX_AVG_AGG_LONG_OVERFLOW,

        /**
         * Support for requesting the "_tier" metadata field.
         */
        METADATA_TIER_FIELD(Build.current().isSnapshot()),
        /**
         * Fix folding of coalesce function
         * https://github.com/elastic/elasticsearch/issues/139344
         */
        FIX_FOLD_COALESCE,

        /**
         * Exceptions parsing date-times are thrown as IllegalArgumentException
         */
        DATE_TIME_EXCEPTIONS_HANDLED,

        /**
         * Enrich works with dense_vector fields
         */
        ENRICH_DENSE_VECTOR_BUGFIX,

        /**
         * Support for dense_vector arithmetic operations (+, -, *, /)
         */
        DENSE_VECTOR_ARITHMETIC,

        /**
         * Support for arithmetic operations (+, -, *, /) between dense_vector and scalar values
         */
        DENSE_VECTOR_SCALAR_ARITHMETIC,

        /**
         * Dense_vector aggregation functions
         */
        DENSE_VECTOR_AGG_FUNCTIONS,
        /**
         * Dense_vector aggregation functions applied over timeseries.
         */
        DENSE_VECTOR_OVER_TIME_AGG_FUNCTIONS,
        /**
         * Marks the move to the hash(doc) % shard_count routing function. Added in #137062.
         */
        ROUTING_FUNCTION_UPDATE,

        /**
         * Adds support for binary operations (such as addition, subtraction, etc.) to the TS|STATS command.
         */
        TS_STATS_BINARY_OPS,

        /**
         * Fix for INLINE STATS GROUP BY null being incorrectly pruned by PruneLeftJoinOnNullMatchingField.
         * For INLINE STATS, the right side of the join can be Aggregate or LocalRelation (when optimized).
         * The join key is always the grouping, and since STATS supports GROUP BY null, pruning the join when
         * the join key (grouping) is null would incorrectly change the query results. This fix ensures
         * PruneLeftJoinOnNullMatchingField only applies to LOOKUP JOIN (where right side is EsRelation).
         * https://github.com/elastic/elasticsearch/issues/139887
         */
        FIX_INLINE_STATS_GROUP_BY_NULL(INLINE_STATS.enabled),

        /**
         * Fix null comparison type check in binary comparisons.
         * Null should be compatible with any type in binary comparisons.
         * https://github.com/elastic/elasticsearch/issues/140460
         */
        FIX_NULL_COMPARISON_TYPE_CHECK,

        /**
         * Adds a conditional block loader for text fields that prefers using the sub-keyword field whenever possible.
         */
        CONDITIONAL_BLOCK_LOADER_FOR_TEXT_FIELDS,

        /**
         * Allow wildcards in FROM METADATA, eg FROM idx METADATA _ind*
         */
        METADATA_WILDCARDS,

        /**
         * Fixes reset calculation in rates where partitioning data into multiple slices can lead to incorrect results.
         */
        RATE_FIX_RESETS_MULTIPLE_SEGMENTS,

        /**
         * Support query approximation.
         */
        APPROXIMATION_V7,

        /**
         * Create a ScoreOperator only when shard contexts are available
         */
        FIX_SCORE_OPERATOR_PLANNING,

        /**
         * Periodically emit partial aggregation results when the number of groups exceeds the threshold.
         */
        PERIODIC_EMIT_PARTIAL_AGGREGATION_RESULTS,

        /**
         * Support for requesting the "_size" metadata field when the mapper-size plugin is enabled.
         */
        METADATA_SIZE_FIELD,

        /**
         * Fix for <a href="https://github.com/elastic/elasticsearch/issues/141627">141627</a>,
         * TO_IP with leading_zeros=octal generates proper warning and returns null when given invalid input.
         */
        FIX_TO_IP_LEADING_ZEROS_OCTAL,

        /**
         * Support for configuring T-Digest elasticsearch field as a time series metric.
         */
        TDIGEST_TIME_SERIES_METRIC,

        /**
         * Support for the {@code TO_EXPONENTIAL_HISTOGRAM} conversion function.
         */
        TO_EXPONENTIAL_HISTOGRAM,

        /**
         * Support for converting {@code exponential_histogram} fields via {@code TO_TDIGEST}.
         */
        TO_TDIGEST_FROM_EXPONENTIAL_HISTOGRAM,

        /**
         * Support for {@code MEDIAN} aggregation on {@code tdigest} type fields.
         */
        TDIGEST_MEDIAN,

        /**
         * Support for {@code FIRST_OVER_TIME} and {@code LAST_OVER_TIME} on {@code tdigest} type fields.
         */
        TDIGEST_FIRST_LAST_OVER_TIME,

        /**
         * A bugfix we applied to the HISTOGRAM_PERCENTILE algorithm on the tdigest type.
         * We previously were using hybrid-digests by accident and now use a merging digest.
         */
        TDIGEST_PERCENTILES_USE_MERGING_DIGEST,

        /**
         * Fix bug with TS command where you can't group on aliases (i.e. `by c = cluster`)
         */
        TS_COMMAND_GROUP_ON_ALIASES,

        /**
         * Implicit SORT @timestamp DESC for TS queries without STATS or explicit SORT.
         */
        TS_IMPLICIT_TIMESTAMP_SORT,

        /**
         * Fixes https://github.com/elastic/elasticsearch/issues/139359
         */
        INLINE_STATS_DROP_GROUPINGS_FIX(INLINE_STATS.enabled),

        /**
         * Support for the MMR result diversification command
         */
        MMR_V2,

        /**
         * Supports the {@code URI_PARTS}) command.
         */
        URI_PARTS_COMMAND,

        /**
         * Support for the METRICS_INFO command.
         */
        METRICS_INFO_COMMAND,

        /**
         * Support for TBUCKET with numeric bucket count and optional from/to parameters.
         */
        TBUCKET_FROM_TO,

        /**
         * Supports the REGISTERED_DOMAIN command.
         */
        REGISTERED_DOMAIN_COMMAND,

        /**
         * The {@code GROK}, {@code DISSECT}, {@code URI_PARTS}, and {@code REGISTERED_DOMAIN}
         * commands accept {@code null} typed parameters and produce {@code null} results.
         */
        STR_COMMANDS_ACCEPT_NULL,

        /**
         * Support for the EXTERNAL command (datasource access). Snapshot-only: the grammar predicates in
         * {@code EsqlBaseParser.g4}/{@code From.g4} read this capability directly to gate the EXTERNAL
         * grammar surface, rather than this capability mirroring a separate build-type check.
         */
        EXTERNAL_COMMAND(Build.current().isSnapshot()),

        /**
         * Support for the EQL source command. Delegates execution to the EQL engine (via
         * {@code EqlSearchAction}) and exposes results under a fixed schema resolved at plan time.
         */
        EQL_COMMAND,

        /**
         * Support for the {@code METADATA} clause on the EQL source command ({@code EQL idx "..." METADATA _index,
         * _id, _source}). Adds the requested provenance columns, pulled from the EQL response envelope.
         */
        EQL_COMMAND_METADATA,

        /**
         * The EQL source command honours {@code SET unmapped_fields} (NULLIFY / LOAD) for fields referenced by
         * downstream ES|QL but absent from the mapping, the same as {@code FROM}. It also loads partially-mapped
         * keyword fields from {@code _source} on multi-index patterns (field-caps produces a
         * {@code PotentiallyUnmappedKeywordEsField} regardless of the setting), matching {@code FROM}.
         */
        EQL_COMMAND_UNMAPPED_FIELDS,

        /**
         * The EQL source command is legal as a subquery source: {@code FROM (EQL idx "..." | ...)} and
         * {@code WHERE x IN (EQL idx "..." | KEEP col)}. This is a separate spec-gate marker so that csv-spec/REST tests
         * exercising the composition surface skip on mixed-version and multi-cluster nodes that lack it, independently of
         * the top-level EQL command. EQL as the upstream of {@code FORK} ({@code EQL ... | FORK (...) (...)}) and as a view
         * body ({@code FROM <view-with-eql-body>}) are covered by {@link #EQL_COMMAND} alone.
         */
        EQL_IN_SUBQUERY,

        /**
         * The EQL source command honours the request {@code filter}.
         */
        EQL_COMMAND_REQUEST_FILTER,

        /**
         * LOOKUP JOIN after the EQL source command resolves its lookup index on the local cluster. Fixes #166162.
         */
        EQL_COMMAND_LOOKUP_JOIN,

        /**
         * The EQL source command takes its number of matches only from {@code WITH {"size"}} (EQL's default of 10, with a warning when
         * used) and {@code LIMIT} only trims rows. Added in #165563.
         */
        EQL_COMMAND_SIZE_INDEPENDENT_OF_LIMIT,

        /**
         * EQL source command errors give positions in both queries, a view named as its target is rejected pointing to {@code FROM},
         * and its synthetic columns shadow mapped fields of the same name, with a warning. Part of #165570.
         */
        EQL_COMMAND_ERRORS_AND_SHADOWED_FIELDS,

        /**
         * The join-keys column of an EQL sequence or sample is named {@code _join_keys}. Added in #171347.
         */
        EQL_COMMAND_UNDERSCORE_JOIN_KEYS,

        /**
         * Support for the EXTERNAL command (datasource access).
         */
        EXTERNAL_CSV_IP_SUPPORT,

        /**
         * Support for the {@code header_row} (and the related {@code column_prefix}) CSV options
         * on the {@code EXTERNAL} command, used to read headerless CSV files.
         */
        EXTERNAL_CSV_HEADER_ROW_OPTION,

        /**
         * Support for the {@code skip_rows} CSV/TSV option, which discards a fixed number of
         * leading content records on the first split of each file before {@code header_row}.
         */
        EXTERNAL_CSV_SKIP_ROWS_OPTION,

        /**
         * The CSV/TSV file-level {@code datetime_format} option compiles to an Elasticsearch
         * {@code DateFormatter} rather than a raw JDK {@code DateTimeFormatter}: zone offsets are honored,
         * date-only patterns parse, and named formats and {@code a||b} composites are accepted.
         */
        EXTERNAL_CSV_DATETIME_FORMAT_ES_DATE_FORMATTER,

        /**
         * Per-file planner-resolved read schema is threaded down to runtime readers via
         * {@code FileSplit.readSchema()}. Pins each file's column layout to the planner's view,
         * preventing reader self-inference that drifts across files in a multi-file glob.
         */
        EXTERNAL_SOURCE_READ_SCHEMA,

        /**
         * External glob resolution accepts {@code file_sort_by} and {@code file_order}, allowing
         * first-file-wins tests and callers to select the schema donor deterministically.
         */
        EXTERNAL_SOURCE_FILE_ORDER_OPTIONS,

        /**
         * A dataset may set {@code partition_sample_size}, and how far a listing was asked to run is part of the
         * listing cache's identity. A query that asks to list the whole glob is therefore never served the prefix
         * a sampling query left behind, whatever order the two arrive in. Gates the spec cases that set a sample
         * small enough to truncate and then read every row of the same dataset.
         */
        EXTERNAL_SOURCE_PARTITION_SAMPLE_SIZE,

        /**
         * A UNION_BY_NAME query keeps files that contribute rows containing only nulls for the
         * projected columns. This matters when a projected, filtered, or grouped column is absent
         * from a file: the file's rows must not disappear merely because its physical projection is empty.
         */
        EXTERNAL_UNION_BY_NAME_PRESERVES_NULL_ONLY_FILES,

        /**
         * A declared CSV schema does not bypass physical row-width validation. Ragged rows are
         * handled by {@code error_mode} before declared-column coercion.
         */
        EXTERNAL_CSV_DECLARED_SCHEMA_ROW_WIDTH_VALIDATION,

        /**
         * Every headered CSV/TSV file binds its columns by its own header, whether the schema was declared or
         * inferred. Older nodes bind an inferred schema by position against the first file.
         */
        EXTERNAL_TEXT_BINDS_BY_FILE_HEADER,

        /**
         * CompressionDelegatingFormatReader forwards the wrapped reader's typed profile status.
         * Older nodes still execute compressed reads but expose an empty {@code format_reader}
         * object in the external-source operator profile.
         */
        EXTERNAL_COMPRESSED_READER_STATUS,

        /**
         * Always-on {@code _file.*} virtual columns ({@code _file.path}, {@code _file.name}, {@code _file.directory},
         * {@code _file.size}, {@code _file.modified}) added to every external-source schema. Older coordinators do
         * not know these columns and fail verification with {@code Unknown column [_file.*]} when CCQ routes a query
         * against a remote cluster on a pre-feature build, so {@code fileMetadata*} csv-spec tests must be gated on
         * this capability rather than on {@link #EXTERNAL_COMMAND}.
         */
        EXTERNAL_SOURCE_FILE_METADATA_COLUMNS,

        /**
         * Standard ES metadata columns ({@code _id}, {@code _index}, {@code _version}, {@code _source}, ...)
         * accepted in the {@code METADATA} clause of external-dataset {@code FROM}. Pre-feature
         * coordinators reject the names with {@code Unknown column}; tests exercising these columns
         * gate on this capability.
         */
        EXTERNAL_SOURCE_STANDARD_METADATA_COLUMNS,

        /**
         * Support for projecting nested STRUCT subfields (e.g. {@code event.action}) from
         * Parquet (Java) and ORC external sources. Gated so format readers that do not yet
         * implement nested support (csv, ndjson, etc.) skip the csv-spec tests until they catch up.
         */
        EXTERNAL_SOURCE_NESTED_STRUCT_PROJECTION,

        /**
         * Correct decoding of a {@code LIST} leaf reached through a {@code STRUCT}
         * (e.g. {@code answers.text} where {@code answers} is {@code struct<text: list<string>>}).
         * Such leaves previously bound to no column descriptor and read as all-null on the Parquet
         * (Java) reader; this capability gates the csv-spec tests that assert the multivalues now
         * round-trip. Separate from {@link #EXTERNAL_SOURCE_NESTED_STRUCT_PROJECTION} so nodes that
         * predate the fix (and other format readers) skip the tests instead of failing them.
         */
        EXTERNAL_SOURCE_LIST_UNDER_STRUCT,

        /**
         * Multi-file external UNION_BY_NAME widens cross-file type disagreements to KEYWORD
         * instead of throwing at planning time. The reconciler emits a warning header per
         * affected column, the per-file ColumnMapping carries a stringification cast, and the
         * reader's output is adapted via SchemaAdaptingIterator. STRICT mode still throws.
         */
        EXTERNAL_UNION_BY_NAME_KEYWORD_FALLBACK,

        /**
         * Omitted {@code schema_resolution} on a new dataset PUT or {@code FROM EXTERNAL} query is
         * {@code first_file_wins}. Cluster-state documents that predate the stored key still hydrate
         * as {@code union_by_name}. Homogeneous csv-spec omit-key tests do not gate on this;
         * mixed-cluster tests that would disagree on omit should.
         */
        EXTERNAL_DEFAULT_SCHEMA_RESOLUTION_FIRST_FILE_WINS,

        /**
         * The {@code partition_detection} and {@code partition_path} dataset settings reach the read path:
         * {@code none} suppresses detection and the Hive column-shadow substitution with it, and
         * {@code template} binds and prunes on the templated column.
         */
        PARTITION_DETECTION_ON_READ_PATH,

        /**
         * A concrete (non-glob) Hive or template path binds partition columns on the coordinator
         * and injects them at read time. Coordinators that predate this skip detection on a single
         * explicit key, so mixed-cluster schema width disagrees. Gates tests, not production.
         */
        PARTITION_DETECTION_ON_A_CONCRETE_FILE,

        /**
         * {@code FROM <dataset>} resolved through the same pipeline as {@code FROM <index>} (Phase 1: dataset-only patterns).
         */
        DATASET_IN_FROM_COMMAND,

        /**
         * Signals that the data_source/dataset CRUD routes ({@code PUT/GET/DELETE /_query/data_source/{name}} and
         * {@code PUT/GET/DELETE /_query/dataset/{name}}) are exposed with {@code @ServerlessScope(Scope.PUBLIC)}.
         * Old nodes in a mixed cluster predate this annotation and will not report this capability via
         * {@code /_capabilities}, so any mixed cluster containing such a node correctly returns
         * {@code supported=false}.
         */
        DATA_SOURCES_SERVERLESS_SCOPE,

        /**
         * A dataset registered on another cluster is invisible to this node's queries instead of failing them: a
         * wildcard that matches one returns that cluster's indices beside it, and the exact qualified name resolves to
         * nothing rather than surfacing a {@code RemoteDatasetNotSupportedException}. Gates the branch in
         * {@code RemoteDatasetInvisibleRestIT}, which runs against a mixed pair under this module's backwards
         * compatibility tasks. Either end reporting this is enough for the dataset to be hidden, since a coordinator
         * that has it never asks its remotes to resolve datasets and a remote that has it clears the option whatever
         * the caller asked; only a pair older on both sides still fails the query naming the dataset.
         */
        REMOTE_DATASETS_ARE_INVISIBLE,

        /**
         * Signals that this node reads the {@code esql.federation.enabled} setting (see {@code Federation}), so a
         * deployment can turn federation on or off per node.
         */
        FEDERATION_ENABLED_SETTING,

        /**
         * {@link org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneRedundantAggregateGroupings} rebuilt a pruned
         * derived external grouping reading the attribute the aggregate actually exposes (e.g. a rename alias) instead of the
         * pre-aggregate attribute it no longer surfaces, fixing the {@code optimized incorrectly due to missing references}
         * verification failure that old coordinators in a mixed cluster still hit.
         * <p>
         * Derived external groupings are no longer pruned at all (see {@link #FIX_DERIVED_EXTERNAL_GROUPING_MULTIVALUE}),
         * so the rebuilt expression this describes no longer exists; the capability still gates the spec that used to
         * fail with the verification error above, which older coordinators can still produce.
         */
        FIX_PRUNE_RENAMED_DERIVED_EXTERNAL_GROUPING,

        /**
         * A present-but-empty field on a string (KEYWORD/TEXT) column in an external CSV/TSV datasource reads as the empty
         * string {@code ""} instead of {@code null}. Genuinely missing fields (a row shorter than the schema) and empty
         * fields on non-string columns still read as {@code null}. Used to gate the affected external csv-spec tests so they
         * are skipped on mixed clusters where a pre-change node still maps empty string cells to {@code null}.
         * <p>
         * Superseded by {@link #EXTERNAL_CSV_BLANK_CELL_NULL_UNLESS_DECLARED} and no longer referenced by any spec: the
         * reading described above now holds only for a strictly declared string column, so gate new cases on that one.
         */
        EXTERNAL_CSV_EMPTY_STRING_NOT_NULL,

        /**
         * External NDJSON resolves dotted field names correctly: {@code {"a":{"b":1}}} and {@code {"a.b":1}} both
         * populate the column {@code a.b}; a scalar {@code a} alongside a dotted {@code a.b} yields two independent
         * columns; duplicate spellings of one column within a record merge into a multivalue.
         * <p>
         * Gates the csv-spec tests that assert this, because it changes results for an ordinary NDJSON read: a
         * pre-change node resolves dotted names by a schema heuristic instead. One of those cases lives in the
         * shared cross-format {@code datasources/external-declared-schema.csv-spec}, which each owning BWC suite
         * executes in both coordinator directions, so the gate skips it against a pre-change node.
         */
        EXTERNAL_NDJSON_DOTTED_FIELD_RESOLUTION,

        /**
         * Datasource file plugins (CSV, ORC, Parquet) no longer return {@code TEXT} types, only {@code KEYWORD}.
         * See <a href="https://github.com/elastic/elasticsearch/pull/145334">#145334</a>. Used to gate the affected
         * {@code datasources/external-basic.csv-spec} tests so they are skipped on mixed clusters where a pre-change
         * coordinator still maps string typed-schema/Parquet-String/ORC-String to {@code TEXT} - see
         * <a href="https://github.com/elastic/elasticsearch/issues/145352">#145352</a> and
         * <a href="https://github.com/elastic/elasticsearch/issues/145353">#145353</a>.
         */
        DATASOURCE_FILE_READERS_NO_TEXT_TYPE,

        /**
         * https://github.com/elastic/elasticsearch/issues/142219
         */
        INLINE_STATS_WITH_CONSTANTS(INLINE_STATS.enabled),

        /**
         * Fix for an ArrayIndexOutOfBoundsException in the aggregation framework when the same field is passed twice.
         * https://github.com/elastic/elasticsearch/issues/142180
         */
        FIX_AGGREGATION_FRAMEWORK_CHANNELS,

        /**
         * Support for the TS_INFO command — per-time-series granularity variant of METRICS_INFO.
         */
        TS_INFO_COMMAND,

        /**
         * Dense_vector SUM aggregation function
         */
        DENSE_VECTOR_SUM_FUNCTION,

        /**
         * Support passing constants and null in the second parameter of FIRST/LAST aggs.
         */
        FIX_AGG_FIRST_LAST_FOLDABLES_IN_SORT_FIELD,

        /**
         * Support for intra-row field references in ROW command.
         * https://github.com/elastic/elasticsearch/issues/140217
         */
        ROW_FIELD_RESOLUTION,

        /**
         * Support aggregating on integers in FIRST/LAST.
         */
        FIRST_LAST_AGG_ON_INTS,

        /**
         * Fix for KQL/QSTR functions failing when used with unmapped fields in NULLIFY mode.
         * Unmapped fields are now added directly to EsRelation output with NULL type instead of using Eval nodes.
         * https://github.com/elastic/elasticsearch/issues/142968
         */
        FIX_UNMAPPED_FIELDS_IN_ESRELATION,

        /**
         * Support for dense_vector equality and inequality operators (==, !=).
         */
        DENSE_VECTOR_EQUALITY,

        /**
         * Fix for not including metadata _doc_count in the _timeseries column
         * https://github.com/elastic/elasticsearch/issues/143464
         */
        FIX_DISPLAYING_TS_DIMENSIONS_IN_METRICS_GROUP_BY_ALL,

        /**
         * Support for the zero_terms_query option in the match function.
         * https://github.com/elastic/elasticsearch/issues/143070
         */
        MATCH_FUNCTION_ZERO_TERMS_QUERY,

        /**
         * Fix for full-text functions failing on renamed fields.
         * https://github.com/elastic/elasticsearch/issues/143859
         */
        FIX_FULL_TEXT_FUNCTIONS_ON_RENAMED_FIELDS,

        /**
         * TOP_SNIPPETS checks that the query is foldable
         */
        TOP_SNIPPETS_FOLDABLE_QUERY_CHECK,

        /**
         * Fixes an analysis bug in {@code FORK} with {@code unmapped_fields="nullify"}.
         * Preserve existing attribute {@code NameId}s so that references from upper plan nodes remain valid after
         * sub-plans are updated. Only genuinely new attributes get fresh NameIds.
         * Keeping the same attributes can have unintended side effects when applying optimizations like constant folding.
         * https://github.com/elastic/elasticsearch/issues/142762
         */
        FIX_FORK_UNMAPPED_NULLIFY,

        /**
         * Support for pushing the ROUND_TO function into field loading via {@code BlockLoaderExpression}.
         */
        ROUND_TO_BLOCK_LOADER(Build.current().isSnapshot()),

        /**
         * Fix for the STATS BY ALL with LIMIT 0.
         * https://github.com/elastic/elasticsearch/issues/144024
         */
        FIX_LIMIT_ZERO_IN_STATS_BY_ALL,

        /**
         * Fix field caps incorrectly synthesizing object parents under subobjects:false (passthrough) mappers,
         * causing false type conflicts in ES|QL when querying across indices.
         * https://github.com/elastic/elasticsearch/issues/144179
         */
        FIX_PASSTHROUGH_FIELD_CAPS_OBJECT_PARENT,

        /**
         * Support for highlight markup in {@code TOP_SNIPPETS} via the {@code highlight} option.
         */
        TOP_SNIPPETS_HIGHLIGHT,

        /**
         * Support for the {@code order} option in {@code TOP_SNIPPETS}.
         */
        TOP_SNIPPETS_ORDER,

        /**
         * Support for the {@code analyzer} option on {@code TOP_SNIPPETS}: choose a registered analyzer
         * (prebuilt or plugin-contributed) by name, or omit it to default to the standard analyzer.
         */
        TOP_SNIPPETS_ANALYZER,

        /**
         * Enables the feature LIMIT n BY expr1, expr2 for retaining at most n docs per group.
         * The feature will not work if we had SORT | LIMIT n BY
         */
        ESQL_LIMIT_BY,

        /**
         * Enables the SORT | LIMIT n BY expr1, expr2 support, see ESQL_LIMIT_BY for more context
         */
        ESQL_TOPN_BY,

        /**
         * Corrects a bug with ENRICH when a shard does not contain an index field and we use LIMIT BY on top
         */
        LIMIT_BY_ENRICH_FIX(ESQL_LIMIT_BY.isEnabled()),

        /**
         * Fix pushdown of LIMIT BY past MV_EXPAND when grouping on expanded fields.
         * See <a href="https://github.com/elastic/elasticsearch/issues/148513">#148513</a>.
         */
        LIMIT_BY_MV_EXPAND_GROUPING_FIX,

        /**
         * Fix window validation in time-series aggregations when TBUCKET uses a numeric target bucket count.
         */
        FIX_TBUCKET_TARGET_COUNT_WINDOW_VALIDATION,

        /**
         * TSDB Temporality support.
         */
        TSDB_TEMPORALITY_SUPPORT_V8,

        /**
         * Support cumulative exponential histograms in _over_time aggregations.
         */
        TSDB_TEMPORALITY_SUPPORT_V9,

        /**
         * Cumulative T-Digests (typically from casting cumulative {@code exponential_histogram} fields to {@code tdigest})
         * are ignored with a warning instead of failing the query.
         */
        TSDB_TEMPORALITY_CUMULATIVE_TDIGEST_WARNING,

        /**
         * Support the null column type for the CHANGE_POINT command
         * <a href="https://github.com/elastic/elasticsearch/pull/144388"></a>
         */
        CHANGE_POINT_SUPPORT_NULL_COLUMN,

        /**
         * MMR fixes for constant folding
         */
        MMR_FOLDABLE_QUERY_VECTOR_FIX,

        /**
         * Support the BY grouping clause in CHANGE_POINT to detect change points independently per group.
         */
        CHANGE_POINT_BY,

        FIX_DIV_ERROR_MESSAGE,

        /**
         * Added {@link org.elasticsearch.xpack.esql.planner.PlannerSettings#DOC_THRESHOLD_AUTO_PARTITIONING}
         */
        AUTO_PARTITION_DOCS_THRESHOLD,

        /**
         * Rename the {@code unmapped_fields} default setting from {@code "fail"} to {@code "default"}.
         * See https://github.com/elastic/elasticsearch/issues/144833
         */
        UNMAPPED_FIELDS_DEFAULT_SETTING_RENAME,

        /**
         * Support window durations that are larger than but not exact multiples of the time bucket
         * for time-series aggregations (e.g., rate(counter, 7 minutes) with TBUCKET(5 minutes)).
         */
        TIME_SERIES_WINDOW_NON_MULTIPLE,

        /**
         * Move rules for TS translation into the Analyzer
         */
        TIME_SERIES_TRANSLATION_IN_ANALYZER,

        /**
         * Fix for {@code SUM(null)} producing a type mismatch after surrogate expansion.
         * See https://github.com/elastic/elasticsearch/issues/144914
         */
        FIX_SUM_OF_NULL_OPTIMIZATION,

        PROPAGATE_EMPTY_RELATION_PAST_JOINS,

        /**
         * Supports the {@code USER_AGENT} command.
         */
        USER_AGENT_COMMAND,

        /**
         * Fix full-text functions being rejected after SAMPLE.
         */
        FIX_SAMPLE_AFTER_KQL_OR_QSTR,
        KEYWORDS_MV_COUNT_AS_SINGLE_VALUE_FIX,

        /**
         * Parquet and ORC filter pushdown for StartsWith (prefix range predicates).
         */
        PARQUET_ORC_STARTS_WITH_PUSHDOWN,

        /**
         * Alias for calling FIRST (or LAST) and only passing the search field. The sort field is implicitly set to @timestamp.
         * These are not time series agg functions.
         */
        EARLIEST_LATEST_AGGS,

        /**
         * Fix for full-text functions (MATCH, MATCH_PHRASE, :) on constant_keyword fields.
         * The optimizer no longer replaces their field arguments with literal constants.
         * See https://github.com/elastic/elasticsearch/issues/145570
         */
        FIX_FULL_TEXT_FUNCTIONS_ON_CONSTANT_KEYWORD,

        /**
         * Fix for {@code PropagateNullable} incorrectly discarding surviving OR branches when
         * a field is constrained by {@code IS NULL} or {@code IS NOT NULL} in the same AND conjunction.
         * Previously {@code (a IS NOT NULL OR p) AND a IS NULL} was optimized to {@code null AND a IS NULL}
         * (dropping {@code p}); now it correctly becomes {@code p AND a IS NULL}.
         * Symmetric fix: {@code (a IS NULL OR p) AND a IS NOT NULL} now correctly becomes
         * {@code p AND a IS NOT NULL} instead of remaining unoptimized.
         * See https://github.com/elastic/elasticsearch/issues/141579
         */
        FIX_PROPAGATE_NULLABLE_OR_DISJUNCTION,

        /**
         * Fix TBUCKET with a numeric bucket count returning a verification exception instead of empty results
         * when the top-level request filter covers a time range with no matching indices.
         * See https://github.com/elastic/elasticsearch/issues/146354
         */
        FIX_TBUCKET_NUMERIC_ON_EMPTY_RANGE,

        /**
         * Support for the {@code EMBEDDING} function for generating dense vector embeddings using the {@code embedding} task type.
         */
        EMBEDDING_FUNCTION,

        /**
         * Fix for {@code STARTS_WITH} and {@code ENDS_WITH} Lucene pushdown on {@code _index}: use wildcard escaping instead of
         * query-parser escaping, and honour the {@code stringLikeOnIndex} flag so the wildcard query forces string matching on metadata
         * fields.
         */
        FIX_STARTS_WITH_ENDS_WITH_PUSHDOWN_ON_INDEX,

        /**
         * Allow evaluatable grouping functions (such as {@code BUCKET}) inside {@code LIMIT ... BY}.
         * Stateful grouping functions (such as {@code CATEGORIZE}) remain restricted to {@code STATS}.
         */
        LIMIT_BY_ALLOW_EVALUATABLE_GROUPING_FUNCTIONS,

        /**
         * Fix for {@link org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushCountQueryAndTagsToSource} incorrectly
         * replacing an {@code AggregateExec} that has multiple aggregate functions (e.g. COUNT + MAX) with an
         * {@code EsStatsQueryExec} that only handles COUNT, when {@code CombineProjections} had removed the grouping key
         * from the aggregates list.
         * <p>
         *     See <a href="https://github.com/elastic/elasticsearch/issues/146479">#146479</a>
         * </p>
         */
        FIX_PUSH_COUNT_QUERY_AND_TAGS_WITH_MULTIPLE_AGGS,

        /**
         * Fix for column pruning in FORK.
         */
        FORK_PRUNE_ALL_COLUMNS_FIX,

        /**
         * Support query approximation with LOOKUP JOIN
         */
        APPROXIMATION_LOOKUP_JOIN_V2,

        /**
         * Support query approximation with INLINE STATS
         */
        APPROXIMATION_INLINE_STATS_V2,

        /**
         * Support for PromQL year() function.
         */
        PROMQL_YEAR,

        /**
         * Unknown PromQL functions now make the error message "Unknown PromQL function".
         */
        PROMQL_RESOLVE_UNKOWN,

        /**
         * Support for PromQL time extraction functions: month(), day_of_month(), day_of_week(), day_of_year(), hour(), minute().
         */
        PROMQL_TIME_FUNCTIONS,

        /**
         * Support for PromQL days_in_month() function.
         */
        PROMQL_DAYS_IN_MONTH,

        /**
         * Support for PromQL timestamp() function.
         */
        PROMQL_TIMESTAMP,

        /**
         * Support for PromQL {@code changes()} function.
         */
        PROMQL_CHANGES(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Support for PromQL {@code predict_linear()} with a literal horizon in seconds.
         */
        PROMQL_PREDICT_LINEAR(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Support for the {@code timeout} option in the {@code COMPLETION} and {@code RERANK} commands
         * and the {@code TEXT_EMBEDDING} function.
         */
        INFERENCE_ACCEPT_TIMEOUT,

        /**
         * Fix on multi-values that were unrolled and were still producing warnings in expressions
         * that do not accept multi-values
         *
         * See https://github.com/elastic/elasticsearch/issues/134706
         */
        FIX_UNROLLED_FOLDABLE_MV_WARNING,

        /**
         * Fix for SET reporting wrong line/column number (-1:-1) in validation errors.
         * see <a href="https://github.com/elastic/elasticsearch/issues/145873">ES|QL: wrong line/column number #145873</a>
         */
        FIX_SET_WRONG_LINE_COLUMN,

        /**
         * Fix for {@code _index LIKE} not supporting the {@code ?} wildcard character.
         * see <a href="https://github.com/elastic/elasticsearch/issues/146364">ES|QL: _index LIKE with ? #146364</a>
         */
        FIX_INDEX_LIKE_QUESTION_MARK_WILDCARD,

        /**
         * Fix query approximation for queries with few source rows, that are expanded
         * (e.g. by MV_EXPAND) into many rows reaching the STATS command.
         */
        APPROXIMATION_FIX_MIN_SOURCE_ROW_COUNT,

        /**
         * Support for expressions (function calls, inline casts) on the LHS of the match operator (:).
         * Requires the grammar change introduced in the same release.
         */
        MATCH_OPERATOR_LHS_EXPRESSION(Build.current().isSnapshot()),

        /**
         * Fix for column pruning when FORK branches return no columns.
         */
        FORK_PROJECT_AWAY_COLUMNS_FIX,

        /**
         * Fix for histogram block loaders (tdigest, exponential_histogram) passing {@code nullsFiltered=true} to
         * sub-block-loaders for min, max and sum. Those sub-fields can be absent for empty histograms even when the
         * histogram field itself is present, so the null-filtered guarantee does not hold for them.
         * See <a href="https://github.com/elastic/elasticsearch/issues/147854">#147854</a>
         */
        FIX_HISTOGRAM_BLOCKLOADERS_ISNULL,

        /**
         * Fix for {@code CompoundOutputEval} commands not implementing {@code SortAgnostic}, causing {@code PruneRedundantOrderBy} to
         * fail when a SORT precedes these commands.
         */
        FIX_COMPOUND_OUTPUT_EVAL_SORT_AGNOSTIC,

        /**
         * Support for {@code unmapped_fields="load"} mode with {@code LOOKUP JOIN}.
         * Previously the combination was rejected at query validation time.
         * see <a href="https://github.com/elastic/elasticsearch/issues/142026">Issue #142026</a>
         */
        OPTIONAL_FIELDS_LOAD_WITH_LOOKUP_JOIN,

        /**
         * Support for {@code unmapped_fields="load"} with {@code FORK}, subqueries and views (previously rejected). See #142033.
         */
        OPTIONAL_FIELDS_LOAD_WITH_FORK_SUBQUERIES_AND_VIEWS,

        /**
         * Under {@code unmapped_fields="load"} or {@code "nullify"}, {@code DROP}ping an unmapped field in one {@code FORK} branch counts
         * as a mention, so the field is surfaced across the branches (materialized from {@code _source} under {@code load}, null-filled
         * under {@code nullify}) and null-filled in the dropping one. Dropping it in every branch surfaces nothing.
         */
        OPTIONAL_FIELDS_FORK_DROP_MATERIALIZES_SIBLINGS,

        /**
         * {@code FORK} unmapped-field alignment skips the right side of an {@code IndependentSubqueryJoin}, so unmapped fields mentioned
         * or dropped only inside an IN subquery (or a {@code JOIN} on a subquery) do not leak into the {@code FORK} output or into
         * sibling branches.
         */
        OPTIONAL_FIELDS_FORK_SKIP_SUBQUERY_SCOPE,

        /**
         * _source and synthetic source with LOAD_ALL
         * Also, proper column ordering after loading all unmapped fields. This covers KEEP, DROP and EVAL generated columns.
         * See https://github.com/elastic/elasticsearch/issues/156381 and https://github.com/elastic/elasticsearch/issues/156433
         */
        OPTIONAL_FIELDS_LOAD_ALL_V2,

        /**
         * Read an unmapped field straight from {@code _source}, so an object value reads as {@code null} rather than as Java's
         * {@code Map.toString()}. Applies to both source modes and to {@code LOAD} as well as {@code LOAD_ALL}.
         * See https://github.com/elastic/elasticsearch/issues/158306.
         */
        OPTIONAL_FIELDS_FIX_UNMAPPED_OBJECT_VALUE(),

        OPTIONAL_FIELDS_LOAD_ALL_NET_ZERO_PROJECTION,

        /**
         * Support for {@code INLINE STATS} under {@code unmapped_fields="LOAD_ALL"}. Only meaningful when
         * {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available.
         */
        OPTIONAL_FIELDS_LOAD_ALL_INLINE_STATS,

        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, queries using LOOKUP JOIN and ENRICH are now supported.
         */
        OPTIONAL_FIELDS_LOAD_ALL_JOIN_AND_ENRICH,

        /**
         * Support for {@code STATS} under {@code unmapped_fields="LOAD_ALL"}.
         * Only meaningful when {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available.
         */
        OPTIONAL_FIELDS_LOAD_ALL_STATS,

        /**
         * Support for {@code FORK} under {@code unmapped_fields="LOAD_ALL"}. Only meaningful when
         * {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available.
         */
        OPTIONAL_FIELDS_LOAD_ALL_FORK,

        /**
        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, the {@code _unmapped_fields} column is the last one of the output, wherever the
         * commands of the query add their own: it used to sit right after the columns of the relation. Only meaningful when
         * {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available. See https://github.com/elastic/elasticsearch/issues/162506.
         */
        OPTIONAL_FIELDS_LOAD_ALL_UNMAPPED_FIELDS_LAST(OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled()),

        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, only {@code KEEP} and {@code DROP} decide which keys {@code _unmapped_fields} holds.
         * A column is a name of its own and leaves the keys as they are, whether it is a mapped field, a field that the query names, or
         * a column that a command adds or shadows (an {@code EVAL} or {@code RENAME} target, a {@code LOOKUP JOIN} or {@code ENRICH}
         * field, a {@code GROK} output). Those used to take the key of the same name out of it. {@code DROP} removes what it matches
         * everywhere, columns and keys, and an exact name as well as a wildcard.
         * Only meaningful when {@link #OPTIONAL_FIELDS_LOAD_ALL_UNMAPPED_FIELDS_LAST} is available. See
         * <a href="https://github.com/elastic/esql-planning/issues/2536">esql-planning#2536</a>.
         */
        OPTIONAL_FIELDS_LOAD_ALL_ONLY_KEEP_AND_DROP_REACH_KEYS(OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled()),

        /**
         * {@code unmapped_fields="LOAD_ALL"} works with the {@code TS} source command, and with {@code METRICS_INFO} and {@code TS_INFO}.
         * A time-series aggregation drops the {@code _unmapped_fields} column like any {@code STATS}, and a {@code TS} query without
         * one returns it like a {@code FROM} does. Only meaningful when {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available. See
         * <a href="https://github.com/elastic/elasticsearch/issues/157190">#157190</a>.
         */
        OPTIONAL_FIELDS_LOAD_ALL_TS(OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled()),

        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, {@code DEDUP} compares the {@code _unmapped_fields} column like any other, so two
         * rows that differ only in unmapped fields are not duplicates. It used to leave the column out of the comparison, and returned
         * the value of an arbitrary row of each group. Only meaningful when {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available. See
         * <a href="https://github.com/elastic/elasticsearch/issues/165558">#165558</a>.
         */
        OPTIONAL_FIELDS_LOAD_ALL_DEDUP_COMPARES_UNMAPPED_FIELDS(OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled()),

        /**
         * Support for {@code GROK}, {@code DISSECT}, {@code MV_EXPAND} and {@code SAMPLE} under {@code unmapped_fields="LOAD_ALL"}.
         * {@code GROK} and {@code DISSECT} read an input field (mapped or unmapped) and add named columns, which shadow an unmapped
         * field of the same name. Expanding a mapped multivalued field with {@code MV_EXPAND} repeats the {@code _unmapped_fields}
         * value across the produced rows, while expanding an unmapped field by name promotes it to a real column. {@code SAMPLE} only
         * drops rows, so {@code _unmapped_fields} is carried through unchanged. Only meaningful when
         * {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available. See https://github.com/elastic/elasticsearch/issues/157189.
         */
        OPTIONAL_FIELDS_LOAD_ALL_GROK_DISSECT_MV_EXPAND_SAMPLE(OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled()),

        /**
         * Support for {@code CHANGE_POINT} under {@code unmapped_fields="LOAD_ALL"}. The command reads a value (and optionally a key) that
         * may be unmapped, promoting it out of {@code _unmapped_fields}, and appends its {@code type} and {@code pvalue} columns, or the
         * names given with {@code AS}, which shadow an unmapped field of the same name. Only meaningful when
         * {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available. See https://github.com/elastic/elasticsearch/issues/157189.
         */
        OPTIONAL_FIELDS_LOAD_ALL_CHANGE_POINT,

        /**
         * Support for {@code IP_LOCATION}, {@code REGISTERED_DOMAIN}, {@code URI_PARTS}, {@code USER_AGENT}, {@code LIMIT BY} and
         * {@code DEDUP} under {@code unmapped_fields="LOAD_ALL"}. See https://github.com/elastic/elasticsearch/issues/157189.
         */
        OPTIONAL_FIELDS_LOAD_ALL_COMPOUND_OUTPUT_LIMIT_BY_DEDUP,

        /**
         * Support for {@code COMPLETION}, {@code DENSE_VECTOR}, {@code RERANK}, {@code FUSE}, {@code HIGHLIGHT} and {@code MMR} under
         * {@code unmapped_fields="LOAD_ALL"}. They do not interact with the {@code _unmapped_fields} column: the ones that add or read
         * columns of their own pass it through, and {@code FUSE}, which groups its input like {@code STATS}, does not return it. Only
         * meaningful when {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available. See https://github.com/elastic/elasticsearch/issues/162706
         * and its siblings.
         */
        OPTIONAL_FIELDS_LOAD_ALL_COMPLETION_RERANK_FUSE_HIGHLIGHT_MMR(OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled()),

        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, a {@code _source} value that says nothing about its field - {@code null},
         * {@code []}, {@code {}} and any nesting of those, e.g. {@code [null]} or {@code {"baz":[null],"inga":{}}} - is dropped where
         * the data node extracts unmapped fields. So a field written that way by every document no longer expands into a column that
         * is null in every row, and where such a value sits in a column another document did fill it reads as {@code null} instead of
         * a stringified {@code "[]"}.
         */
        OPTIONAL_FIELDS_LOAD_ALL_SKIPS_VALUELESS_FIELDS,

        /**
         * Support for {@code FROM} subqueries under {@code unmapped_fields="LOAD_ALL"}.
         * Only meaningful when {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available.
         */
        OPTIONAL_FIELDS_LOAD_ALL_SUBQUERIES,

        /**
         * {@code WHERE IN} / {@code NOT IN} under {@code unmapped_fields="LOAD_ALL"}.
         * Separate from {@link #OPTIONAL_FIELDS_LOAD_ALL_SUBQUERIES} so nodes that only support FROM subqueries skip these tests.
         */
        OPTIONAL_FIELDS_LOAD_ALL_WHERE_IN_SUBQUERY,

        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, a {@code KEEP} or {@code DROP} wildcard with a backquoted text (e.g. {@code `tags`*})
         * matches unmapped fields like its unquoted spelling, keeping the backquoted characters literal.
         * See https://github.com/elastic/elasticsearch/issues/158466.
         */
        OPTIONAL_FIELDS_LOAD_ALL_QUOTED_PATTERNS,

        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, the keys of a mapped field whose type takes an object as its value are
         * not discovered on the shard that maps it: they are part of its value.
         */
        OPTIONAL_FIELDS_LOAD_ALL_SKIPS_BELOW_MAPPED_FIELDS,

        /**
         * Under {@code unmapped_fields="LOAD"} and {@code "LOAD_ALL"}, a shard returns null for a key of a mapped field whose
         * type takes an object as its value, named or discovered: the key is part of that value.
         */
        OPTIONAL_FIELDS_NOTHING_BELOW_MAPPED_FIELDS,

        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, the unmapped fields discovered in {@code _source} are returned as a single
         * {@code _unmapped_fields} column of type {@code source} holding a flattened JSON object per row, instead of one column
         * per field. Supersedes the per-field column layout and the cap on the number of expanded fields.
         * See https://github.com/elastic/elasticsearch/issues/161717.
         */
        OPTIONAL_FIELDS_LOAD_ALL_SINGLE_SOURCE_COLUMN,

        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, the shard writes the {@code _unmapped_fields} column: one key per unmapped field
         * that would reach the output of the query if it were mapped, in the order the fields are first found in {@code _source}.
         */
        OPTIONAL_FIELDS_LOAD_ALL_COLUMN_FROM_SHARD,

        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, a query that has a column named {@code _unmapped_fields} of its own is not given
         * the column of unmapped fields, and a warning says so.
         */
        OPTIONAL_FIELDS_LOAD_ALL_NAME_COLLISION_WARNING,

        /**
         * {@code unmapped_fields="LOAD_ALL"} may be used with views. A view is a boundary the setting does not reach into, as
         * for {@code LOAD}: nothing is loaded from {@code _source} inside a view body. A view has no {@code _unmapped_fields}
         * column, which unions null-fill where a sibling branch has one, and the unmapped fields it does not output are null.
         * Only meaningful when {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available.
         */
        OPTIONAL_FIELDS_LOAD_ALL_VIEWS(OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled()),

        /**
         * Support for the {@code ==} operator on the root of a {@code flattened} field in ES|QL.
         */
        FN_EQUALS_FLATTENED,

        /**
         * Support for the {@code !=} operator on the root of a {@code flattened} field in ES|QL.
         */
        FN_NOT_EQUALS_FLATTENED,

        /**
         * Support for using a {@code flattened} field as a grouping key in
         * {@code STATS … BY} and {@code LIMIT N BY}.
         */
        GROUP_BY_FLATTENED,

        /**
         * Support for using a {@code double_range} as a grouping key in
         * {@code STATS … BY} and {@code LIMIT N BY}.
         */
        GROUP_BY_DOUBLE_RANGE,

        /**
         * Fix for {@code ReorderLimitProjectAndOrderBy} unconditionally lifting an {@code OrderBy} above a renaming/dropping
         * {@code Project}: it now rewrites the {@code OrderBy}'s references through the {@code Project}'s aliases (so a sort on
         * a renamed column stays valid) and bails out of the swap if a referenced column is dropped altogether.
         * <p>
         *     See <a href="https://github.com/elastic/elasticsearch/issues/148612">#148612</a>.
         * </p>
         */
        FIX_REORDER_LIMIT_PROJECT_AND_ORDER_BY_PRESERVES_REFS,

        /**
         * Supports the {@code IP_LOCATION} command.
         */
        IP_LOCATION_COMMAND,

        /**
         * Support query approximation with FORK and subqueries.
         */
        APPROXIMATION_FORK,

        /**
         * Support FIRST aggregation on extended types: version, unsigned_long, geo_point,
         * cartesian_point, geo_shape, cartesian_shape, geohash, geotile, geohex.
         */
        FIRST_AGG_EXTENDED_TYPES,

        /**
         * Support FIRST and EARLIEST aggregation on the remaining types: dense_vector, exponential_histogram, tdigest.
         */
        FIRST_AGG_EXTENDED_TYPES_2,

        /**
         * Support FIRST and EARLIEST aggregation on the flattened data type.
         */
        FIRST_AGG_EXTENDED_TYPES_3,

        /**
         * FUSE uses FIRST(col, NULL) instead of VALUES for passthrough columns,
         * enabling dense_vector, exponential_histogram, and tdigest fields to
         * flow through FORK + FUSE hybrid-search pipelines.
         */
        FUSE_PASSTHROUGH_WITH_FIRST,

        /**
         * Support for the {@code DEDUP} command, which removes duplicate rows from the result set.
         */
        DEDUP_COMMAND,

        /** Support for the {@code DECISION} command. */
        DECISION_COMMAND,

        /**
         * Support for VALUES with date_range type.
         */
        VALUES_DATE_RANGE(DATE_RANGE_FIELD_TYPE_V6.isEnabled()),

        /**
         * Support for COALESCE with date_range type.
         */
        COALESCE_DATE_RANGE(DATE_RANGE_FIELD_TYPE_V6.isEnabled()),

        /**
         * Support for CASE with date_range type.
         */
        CASE_DATE_RANGE(DATE_RANGE_FIELD_TYPE_V6.isEnabled()),

        /**
         * Support for equality (==, !=) and IN with date_range type.
         */
        EQUALITY_DATE_RANGE(DATE_RANGE_FIELD_TYPE_V6.isEnabled()),

        /**
         * Fix TopN encoding/decoding of {@code long_range} values.
         * <a href="https://github.com/elastic/elasticsearch/issues/150383">#150383</a>
         */
        FIX_TOPN_LONG_RANGE_ENCODING(DATE_RANGE_FIELD_TYPE_V6.isEnabled()),

        /**
         * Support for MV_FIRST and MV_LAST with date_range type.
         */
        MV_FIRST_LAST_DATE_RANGE(DATE_RANGE_FIELD_TYPE_V6.isEnabled()),

        /**
         * Support for COUNT, COUNT_APPROXIMATE, PRESENT, ABSENT, MV_COUNT with date_range type.
         */
        AGG_BASIC_DATE_RANGE(DATE_RANGE_FIELD_TYPE_V6.isEnabled()),

        /**
         * Support for ESQL parameters in PromQL label matchers:
         * <a href="https://github.com/elastic/elasticsearch/issues/148620">#148620</a>
         */
        PROMQL_LABEL_MATCHER_PARAMS,

        /**
         * Support for identifier parameters in PromQL label lists:
         * <a href="https://github.com/elastic/elasticsearch/issues/152500">#152500</a>
         */
        PROMQL_LABEL_LIST_IDENTIFIER_PARAMS,

        /**
         * Fix for PromQL scalar integer division losing the fractional part.
         * Integer literals like {@code 4/6} were folded with integer division (result: 0)
         * instead of float64 division (result: ~0.667).
         * https://github.com/elastic/elasticsearch/issues/149792
         */
        FIX_PROMQL_SCALAR_FLOAT_DIV,

        /**
         * Fix for PromQL constant scalar expressions (e.g. {@code 3.14}, {@code pi()}) that were previously
         * evaluated through the full PromqlCommand pipeline and produced no results when the index was empty.
         * They are now folded at planning time and emitted as a {@code ROW} without touching the index.
         */
        FIX_PROMQL_SCALAR_CONSTANT_RESULTS,

        /**
         * PromQL {@code quantile} and {@code quantile_over_time} take the quantile φ in the range [0, 1], but the
         * φ value was passed straight through to the ES|QL {@code PERCENTILE} aggregation (which expects [0, 100]),
         * so e.g. {@code quantile(1.0, x)} returned ≈ the minimum instead of the maximum. φ is now scaled by 100.
         */
        FIX_PROMQL_QUANTILE_SCALE,

        /**
         * PromQL binary operators between aggregates with the same grouping keys fuse into one aggregate. The fuse renamed
         * the grouping columns along with the value aggregates, so over a {@code labels.*} passthrough index the command
         * projection could no longer find the declared label by its canonical name and the plan failed verification with
         * "missing references". Grouping columns now keep their names through the fuse.
         */
        FIX_PROMQL_FUSED_BINARY_OP_LABELS,

        /**
         * PromQL math and arithmetic now preserve non-finite IEEE-754 results ({@code NaN}, {@code +Inf},
         * {@code -Inf}) instead of dropping the series, matching Prometheus. Affects e.g. {@code metric * Inf},
         * {@code metric * NaN}, {@code metric / 0}, {@code metric % 0}, {@code sqrt(-x)}, {@code ln(-x)},
         * {@code log2(-x)}, {@code log10(-x)}, and {@code clamp(metric, max, min)} when {@code min > max}.
         */
        PROMQL_NON_FINITE_MATH,

        /**
         * Bugfix in query approximation to not rewrite non-approximable FORK branches:
         * <a href="https://github.com/elastic/elasticsearch/issues/149501">#149501</a>
         */
        APPROXIMATION_FIX_NON_APPROXIMABLE_FORK_BRANCHES,

        /**
         * Bugfix in query approximation to not produce confidence intervals for multivalued functions.
         */
        APPROXIMATION_FIX_MV_FUNCTIONS,

        /**
         * Support for PromQL {@code histogram_count()}, {@code histogram_sum()} and {@code histogram_avg()} on native histograms.
         */
        PROMQL_HISTOGRAM_SUM_COUNT_AVG,

        /**
         * Support for PromQL {@code increase()} on exponential histograms.
         */
        PROMQL_INCREASE_ON_HISTOGRAM,

        /**
         * Support for PromQL {@code sum()} operator on exponential histograms.
         */
        PROMQL_SUM_ON_HISTOGRAM,

        /**
         * Support for the {@code HIGHLIGHT} command.
         */
        HIGHLIGHT_V6,

        /**
         * Support for deriving the {@code HIGHLIGHT} query and target fields, including {@code ON *}.
         */
        HIGHLIGHT_IMPLICIT_QUERY_AND_FIELDS,

        /**
         * HIGHLIGHT tokenizes each mapped text field with its index analyzer, and each TO_TEXT column with its
         * declared analyzer. Query leaf analyzers shape only their own query terms, while WITH overrides every field's
         * values analyzer. When the queried indices disagree on an ON field's analyzer, HIGHLIGHT tokenizes each row
         * with the analyzer of the index it came from. For rows with no single source index, like those STATS produces,
         * HIGHLIGHT falls back to {@code standard} and emits a warning.
         */
        HIGHLIGHT_MAPPING_ANALYZER,

        /**
         * Support for PromQL {@code histogram_quantile()} over classic histograms with {@code le} buckets.
         */
        PROMQL_HISTOGRAM_QUANTILE,

        /**
         * Support for the top-level PromQL {@code or} (UNION) set operator between two instant vectors.
         */
        PROMQL_SET_OPERATOR_UNION,

        /**
         * PromQL {@code or} keeps one row per step and label set, the left operand's. It matched its operands on every
         * column an operand's plan carried, not only on the step and the labels of the result: the values of the operands
         * of a binary operator between two aggregates, as in {@code sum(a) / sum(b) or vector(0)}, or the labels a
         * {@code topk by (...)} ranks within. No other operand has those columns, so its series stayed in the result
         * beside the left operand's, or the query failed where two operands carried such a column in different types.
         */
        FIX_PROMQL_OR_MATCHES_ON_RESULT_LABELS,

        /**
         * Support for PromQL {@code histogram_quantile()} over classic histograms where {@code le} is not an explicit
         * child output.
         */
        PROMQL_HISTOGRAM_QUANTILE_IMPLICIT_LE,

        /**
         * Support for PromQL {@code histogram_quantile()} over exponential (native) histograms.
         */
        PROMQL_HISTOGRAM_QUANTILE_EXPONENTIAL,

        /**
         * Fixes a bug in the planner where {@code TS} queries without an outer aggregation (group by all)
         * would wrongly fail with an {@link IllegalStateException} if any aggregation had a filter.
         */
        FIX_GROUP_BY_ALL_AGGREGATION_FILTERS,

        /**
         * Fix for PromQL {@code without} and ES|QL {@code TS_WITHOUT}: passthrough alias names (e.g. OTel
         * {@code cpu} for the concrete dimension {@code attributes.cpu}) are now correctly resolved in the
         * {@code _timeseries} block loader so excluded labels are actually removed from the series key.
         * https://github.com/elastic/elasticsearch/issues/151540
         */
        FIX_TS_BLOCK_LOADER_PASSTHROUGH_ALIASING,

        /**
         * Support for the {@code _slice} metadata field in ES|QL, available on indices with
         * {@code index.slice.enabled: true}. Backed by the {@code _routing} sorted doc values field.
         * Enables {@code FROM index METADATA _slice}, {@code KEEP _slice}, and pushable
         * {@code WHERE _slice ==} / {@code LIKE} / {@code RLIKE} filters.
         */
        METADATA_SLICE,

        /**
         * A source reads the slices selected by a {@code _slice == <literal>} or {@code _slice IN (<literals>)} condition that
         * filters it before any {@code LIMIT} or {@code STATS}. A knn function fails on a slice-enabled index without one.
         */
        SLICE_SELECTION_FROM_FILTER,

        /**
         * Support for the {@code _class} and {@code _name} metadata fields: {@code _class} is the kind
         * of relation the row came from and {@code _name} is that relation's own name. Enables
         * {@code FROM <relation> METADATA _class, _name} on an index and on a dataset. A view answers
         * neither: referencing either column on a query that names one fails with
         * {@code Unknown column}, unless the view resolves to its own branch alongside another source,
         * where they bind and the view's rows answer NULL.
         */
        METADATA_CLASS_AND_NAME,

        /**
         * Support LAST and LATEST aggregation on the same extended field types as FIRST and EARLIEST
         * (version, unsigned_long, spatial, spatial-grid, dense_vector, exponential_histogram, tdigest,
         * flattened).
         */
        LAST_AGG_EXTENDED_TYPES,

        /**
         * An empty list passed as a query parameter (named or positional) is treated as null
         * instead of producing an NPE. A defined-but-null param used in an identifier or pattern
         * position produces a clean parsing error instead of silently yielding an empty column name.
         * See <a href="https://github.com/elastic/elasticsearch/issues/147448">#147448</a>.
         */
        EMPTY_LIST_PARAM_AS_NULL,

        /**
         * Invalid BBOX envelopes (e.g. maxY &lt; minY, or maxX &lt; minX for cartesian coordinates) are now
         * consistently handled as a null result with a registered warning, both at fold time and at
         * runtime, instead of either being silently accepted (cartesian x-ordering was never validated) or
         * causing an uncaught exception in downstream consumers (ST_GEOHASH/ST_GEOTILE/ST_GEOHEX bounds,
         * ST_DISTANCE, ST_INTERSECTS/ST_DISJOINT/etc. pushdown to Lucene).
         * See <a href="https://github.com/elastic/elasticsearch/pull/152877">#152877</a>.
         */
        SPATIAL_BBOX_VALIDATION_FIX,

        /**
         * Support for lambda expression syntax (e.g. {@code x -> x + 1}) as function arguments.
         * Syntax only for now: no function accepts a lambda argument yet.
         */
        LAMBDA_SYNTAX(Build.current().isSnapshot()),

        /**
         * Fix for MATCH with fuzziness on version fields throwing a ClassCastException when lenient is false.
         * See <a href="https://github.com/elastic/elasticsearch/issues/154068">#154068</a>
         */
        FIX_MATCH_FUZZINESS_ON_VERSION_FIELD,

        /**
         * Fix BUCKET with bucket counts larger than MAX_INT (previously overflowed).
         * See: <a href="https://github.com/elastic/elasticsearch/issues/153389">#153389</a>
         */
        FIX_BUCKET_LARGE_NUMBER_OF_BUCKETS,

        /**
         * Fix {@code ReplaceRoundToWithQueryAndTags} throwing a {@code ClassCastException} when {@code ROUND_TO}'s first argument
         * is a function (e.g. {@code ROUND_TO(BYTE_LENGTH(field), ...)}) rather than a bare field.
         * See <a href="https://github.com/elastic/elasticsearch/issues/154315">#154315</a>
         */
        FIX_ROUND_TO_QUERY_AND_TAGS_OVER_FUNCTION,

        /**
         * Support for the PromQL {@code topk()} order-statistic aggregation.
         */
        PROMQL_TOPK,

        /**
         * Support for the PromQL {@code bottomk()} order-statistic aggregation.
         */
        PROMQL_BOTTOMK,

        /**
         * Support for the PromQL {@code limitk()} arbitrary-selection function.
         */
        PROMQL_LIMITK,

        /**
         * Support for the PromQL {@code limit_ratio()} streaming-sampled fraction function.
         */
        PROMQL_LIMIT_RATIO,

        /**
         * Support for PromQL {@code histogram_fraction()} on native histograms.
         */
        PROMQL_HISTOGRAM_FRACTION,

        /**
         * Support for PromQL {@code histogram_fraction()} over classic histograms with {@code le} buckets.
         */
        PROMQL_HISTOGRAM_FRACTION_CLASSIC,

        /**
         * Fix PromQL {@code topk()} over an already-aggregated vector (e.g. {@code topk(k, sum by (...) (...))}).
         * The outer aggregate must wrap the passthrough value in {@code VALUES} so physical planning registers it
         * in the layout; without that, execution fails with {@code can't find input for [topk(...)]}.
         */
        FIX_PROMQL_TOPK_OVER_AGGREGATE,

        /**
         * Fix PromQL {@code scalar()} of a vector reading nothing but the step, such as {@code scalar(vector(time()))}: it is
         * that expression at every step, rather than an aggregate over the documents of the index, which answered
         * {@code NaN} alone and failed beside a vector.
         */
        FIX_PROMQL_SCALAR_OF_STEP_EXPRESSION,

        /**
         * Support for the PromQL {@code label_replace} and {@code label_join} metadata-manipulation functions, when the
         * derived destination label is consumed by an enclosing {@code by(...)} aggregation. The destination may be a new
         * label or may overwrite a stored label (a dimension or {@code __name__}).
         */
        PROMQL_LABEL_FUNCTIONS(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Support for PromQL {@code label_replace} and {@code label_join} placed above a {@code by(...)} aggregation without
         * an enclosing aggregation of their own - as a top-level expression or under an across-series reduction such as
         * {@code topk} - when the derived label is not one of the aggregate's groupings. The derived identity then only
         * refines the aggregate's, so no two series can collapse onto one label set.
         */
        PROMQL_LABEL_FUNCTIONS_V2(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * PromQL {@code label_join} whose result is empty, such as a join of no labels, removes the destination label as in
         * Prometheus, rather than setting it to the empty string.
         */
        FIX_PROMQL_LABEL_JOIN_EMPTY_REMOVES_LABEL(PROMQL_LABEL_FUNCTIONS.isEnabled()),

        /**
         * Gates the tests of PromQL value transforms, range functions other than {@code first_over_time}/{@code last_over_time},
         * and arithmetic dropping a {@code __name__} stored as a label, as Prometheus does. Only with the label container
         * functions: an {@code or} matches its branches on the labels without the name, which only they derive.
         */
        FIX_PROMQL_DROP_STORED_METRIC_NAME(PromqlCommand.TIMESERIES_METADATA_FUNCTIONS_FEATURE_FLAG),

        /**
         * A PromQL {@code without} drops the metric name, as Prometheus does: a {@code __name__} the source stores and one a
         * function derives.
         */
        FIX_PROMQL_WITHOUT_DROPS_METRIC_NAME(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * PromQL comparisons below the top level and between two vectors, and a filter comparison against a scalar on either
         * side, such as {@code 100 < x} or {@code x > scalar(sum(y))}, which keeps the vector's value.
         */
        PROMQL_COMPARISONS_ANYWHERE(PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled()),

        /**
         * PromQL arithmetic and comparison operators over operands that cannot share one aggregate, such as different
         * {@code offset}s, different windows in an instant query, an aggregate beside a raw vector or {@code count_values},
         * {@code topk}, {@code bottomk}, {@code limitk}, {@code limit_ratio}, and {@code scalar()} beside a labeled vector,
         * and vector matching with {@code on}, {@code ignoring}, {@code group_left} or {@code group_right} over operands
         * that keep their labels in the time series metadata. Gates csv-spec coverage of those shapes.
         */
        PROMQL_BINARY_INDEPENDENT_JOIN(PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled()),
        /**
         * Support for the PromQL {@code sort} and {@code sort_desc} functions, which order an instant vector by sample value.
         */
        PROMQL_SORT(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Support for the PromQL {@code sort_by_label} and {@code sort_by_label_desc} functions, which order an instant
         * vector by label values in natural order.
         */
        PROMQL_SORT_BY_LABEL(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Support for the PromQL {@code count_values} aggregation, which counts the elements sharing each sample value and
         * exposes the value as a label.
         */
        PROMQL_COUNT_VALUES(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Support for the PromQL {@code absent} function, which returns {@code 1} at every evaluation step where its instant
         * vector argument has no element.
         */
        PROMQL_ABSENT(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * PromQL label matchers {@code =~} and {@code !~} read their regex in RE2 syntax, as Prometheus does, rather than in
         * Lucene's regexp syntax.
         */
        PROMQL_RE2_LABEL_MATCHERS(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Fix PromQL {@code count_values} over a metric the index does not map: like Prometheus, it gives no element rather than
         * failing to plan.
         */
        FIX_PROMQL_COUNT_VALUES_ABSENT_METRIC(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Fix PromQL {@code clamp}, {@code clamp_min} and {@code clamp_max} over a metric no index maps: like Prometheus, no
         * element, rather than failing with {@code 'field' must not be null in clamp()}.
         */
        FIX_PROMQL_CLAMP_UNMAPPED_METRIC(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * Fix PromQL {@code offset 0s}, {@code offset 0m} and the like: like Prometheus, a zero offset is no offset, rather than
         * being rejected as a zero duration. A range or a subquery resolution of zero is still rejected.
         */
        FIX_PROMQL_ZERO_OFFSET(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * PromQL {@code sort} and {@code sort_desc} below the top level. They pass their input through, and the result keeps
         * their order through steps that pass the values through unchanged.
         */
        PROMQL_SORT_BELOW_TOP_LEVEL(PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled()),

        /**
         * PromQL {@code histogram_quantile} and {@code histogram_fraction} over {@code topk}, {@code bottomk}, {@code limitk},
         * {@code limit_ratio} or a {@code without(...)} aggregate: the buckets regroup by the label container without {@code le}.
         * It takes the label container functions, so it is on only where {@link #PROMQL_TIMESERIES_METADATA_FUNCTIONS} is.
         */
        PROMQL_HISTOGRAM_OVER_REDUCTION_OR_WITHOUT(PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled()),

        /**
         * PromQL {@code topk}, {@code bottomk}, {@code limitk} and {@code limit_ratio} with {@code without(...)}: they partition
         * by every label of a series but the listed ones and the metric name. It takes the label container functions, so it is
         * on only where {@link #PROMQL_TIMESERIES_METADATA_FUNCTIONS} is.
         */
        PROMQL_REDUCTION_WITHOUT(PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled()),

        /**
         * PromQL {@code without(...)} over another {@code without(...)}: each level leaves out its own labels from what the level
         * below kept. It takes the label container functions, so it is on only where {@link #PROMQL_TIMESERIES_METADATA_FUNCTIONS}
         * is.
         */
        PROMQL_NESTED_WITHOUT(PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled()),

        /**
         * PromQL {@code label_replace} and {@code label_join} anywhere, over any expression, and overwriting a label.
         */
        PROMQL_LABEL_FUNCTIONS_ANYWHERE(PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled()),

        /**
         * PromQL {@code and} and {@code unless}, and {@code or} with {@code on(...)}/{@code ignoring(...)} or below the top
         * level: {@code or} keeps every left series and the right series no left series matches.
         */
        PROMQL_SET_OPERATOR_MATCHING(PROMQL_TIMESERIES_METADATA_FUNCTIONS.isEnabled()),

        /**
         * Fix PromQL {@code count_over_time} and {@code present_over_time} over a series without a sample in the window,
         * and {@code count} over a group without a valued series: like Prometheus, they emit no element rather than
         * {@code 0}. {@code absent_over_time} likewise emits no element for a series with a sample, nor for a series its
         * operand does not select. {@code count} and {@code count_over_time} of histograms count the histograms, not their
         * observations.
         */
        FIX_PROMQL_EMPTY_RANGE_IS_NO_ELEMENT(PROMQL_COMMAND_V0.isEnabled()),

        /**
         * A view whose body is {@code PROMQL} nullifies missing labels and metrics in its own scope, whatever the caller
         * {@code SET}s, as the same {@code PROMQL} does directly, rather than failing with "Unknown column" under a caller
         * {@code SET unmapped_fields}. A {@code PROMQL} inside a view no longer makes the caller's query nullify, and the
         * sources of a view's {@code PROMQL} are read back against the view's query on data nodes.
         */
        FIX_PROMQL_VIEW_WITH_CALLER_UNMAPPED_FIELDS,

        /**
         * Fix mixing of millisecond roundings with nanosecond timestamps in time-series aggregations over
         * {@code date_nanos} indices. This covers window bucket expansion, the window merge in the final
         * aggregation, the window row filter for windows smaller than the time bucket, and the neighbor-bucket
         * lookup used by rate interpolation.
         */
        FIX_TIME_SERIES_DATE_NANOS_MIXED_ROUNDING,

        /**
         * Fix multi value unsigned long conversion to aggregate metric double
         */
        FIX_UNSIGNED_LONG_TO_AGGREGATE_METRIC_DOUBLE,

        /**
         * Constant folding of logical operators ({@code AND}, {@code OR}, {@code NOT}) applied to multivalue
         * constants returns {@code null}, matching runtime semantics, instead of throwing a {@code ClassCastException}.
         */
        FIX_LOGICAL_OPERATORS_FOLDING_ON_MULTIVALUE_CONSTANTS,

        /**
         * Support for the {@code {"include_empty_buckets": true}} option on the {@code BUCKET} grouping function, which
         * makes {@code STATS ... BY BUCKET(...)} emit empty buckets (filled with zero/null aggregate values) across the
         * whole {@code from}..{@code to} range.
         */
        BUCKET_INCLUDE_EMPTY_BUCKETS,

        /**
         * {@code InferIsNotNull} now only infers {@code IS NOT NULL} on the root fields of an
         * {@code IS NOT NULL} predicate through null-propagating expressions (an allow-list).
         * See: <a href="https://github.com/elastic/elasticsearch/issues/155101">#155101</a>
         */
        FIX_INFER_IS_NOT_NULL_ALLOWLIST,

        /**
         * A {@code TS} aggregation whose time bucket is named after the timestamp field, e.g.
         * {@code TS metrics | STATS max(cost) BY @timestamp = BUCKET(@timestamp, 1 minute)}, no longer fails with
         * {@code optimized incorrectly due to missing references [@timestamp]}: the internal first-pass bucket alias no
         * longer shadows the field that the per-time-series aggregation reads.
         * See: <a href="https://github.com/elastic/elasticsearch/issues/153030">#153030</a>
         */
        FIX_TS_TIME_BUCKET_NAMED_AFTER_TIMESTAMP,

        /**
         * When {@link org.elasticsearch.xpack.esql.optimizer.rules.logical.TranslateTimeSeriesAggregate} expands a
         * {@code TS} {@code STATS} with PackDims, drop second-pass aggregate aliases whose names collide with a
         * grouping key (grouping wins), matching non-TS {@code STATS} shadowing via
         * {@link org.elasticsearch.xpack.esql.optimizer.rules.logical.RemoveStatsOverride}. Without this, the rewrite
         * emits {@code Project[[alias, grouping]]} with duplicate names and post-optimization verification fails.
         * See <a href="https://github.com/elastic/elasticsearch/issues/153507">#153507</a>.
         */
        FIX_TS_STATS_ALIAS_GROUPING_SHADOW,

        /**
         * {@code TS} {@code STATS} with a {@code TBUCKET}/{@code TSTEP} bucket count and no timestamp bounds
         * no longer trips the surrogate invariant before verification runs: translation is skipped so
         * verification rejects the query with the intended missing-bounds error.
         * See <a href="https://github.com/elastic/elasticsearch/issues/159602">#159602</a>.
         */
        FIX_TS_TBUCKET_MISSING_BOUNDS,

        /**
         * CHANGE_POINT now uses EventDetector (multiple events, log-space p-values), which can report
         * a change point at a slightly different bucket and with different p-values than the previous
         * implementation.
         */
        CHANGE_POINT_MULTIPLE_EVENTS,

        /**
         * Fix for {@link org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushTopNToSource} pushing only a
         * pushable <em>prefix</em> of a compound {@code SORT}'s keys together with the full {@code LIMIT}. Lucene then
         * truncated to {@code LIMIT} documents ordered by that prefix alone, so when the prefix had ties straddling the
         * limit boundary, documents the full sort would have ranked into the top-N were dropped at the source and could
         * never be recovered - returning wrong results (e.g. {@code SORT score, ABS(x) | LIMIT n}). The compound TopN is
         * now pushed only when every sort key is pushable.
         * See <a href="https://github.com/elastic/elasticsearch/pull/155923">#155923</a>.
         */
        FIX_PARTIAL_PREFIX_COMPOUND_TOPN_PUSHDOWN,

        /**
         * Time-series windows are dispatched per aggregate: the time bucket is pure emission cadence and each
         * aggregate independently decomposes its window as {@code W = k * B + r}, aggregating {@code k} full buckets
         * plus the state of a partial sibling aggregate over the trailing remainder. Replaces the GCD sub-bucketing
         * of {@link #TIME_SERIES_WINDOW_NON_MULTIPLE}, lifts its 128 sub-bucket limit, and supports combining
         * windows smaller than the time bucket with non-multiple windows in the same aggregation.
         */
        PER_AGGREGATE_WINDOWS,

        /**
         * Don't approximate queries of the form {@code STATS COUNT() BY BUCKET(date, ...)},
         * because they are efficiently pushed down to Lucene.
         */
        APPROXIMATION_FIX_COUNT_HISTOGRAM,

        /**
         * Report in the response whether query approximation was applied.
         */
        APPROXIMATION_APPLIED_RESPONSE,

        /**
         * Fix for {@link org.elasticsearch.xpack.esql.optimizer.rules.logical.TranslateTimeSeriesAggregate} placing
         * constant literal aggregates (e.g. {@code metric_type = "cost"}) in the inner {@code TimeSeriesAggregate}
         * instead of the outer {@code Aggregate}. Without this fix the outer aggregate does not produce the literal
         * column, causing {@code Plan [...] optimized incorrectly due to missing references} after
         * {@code CombineProjections} drops it.
         */
        TS_STATS_LITERAL_AGG_FIX,

        /**
         * KNN function support for runtime expressions, not just ES mapped fields.
         */
        KNN_RUNTIME_FIELD,

        /**
         * Support for {@code MATCH}, {@code MATCH_PHRASE}, and the match operator in a {@code WHERE}
         * clause after {@code INLINE STATS}.
         * See <a href="https://github.com/elastic/elasticsearch/issues/144831">#144831</a>.
         */
        FULL_TEXT_FUNCTIONS_AFTER_INLINE_STATS(INLINE_STATS.enabled),

        /**
         * Support partitioning in aggregations
         */
        PARTITIONING_AGGREGATIONS(),

        /**
         * Support for the FILLNULL command that replaces null values with defaults or with user-specified value.
         */
        FILLNULL,

        /**
         * {@code FILLNULL} under {@code unmapped_fields="LOAD_ALL"}, where {@code ON *} leaves {@code _unmapped_fields} alone, and filled
         * columns that keep their ids when a field below is rewritten in place (e.g. {@code text} in some indices, unmapped in others).
         */
        OPTIONAL_FIELDS_LOAD_ALL_FILLNULL(FILLNULL.isEnabled()),

        /**
         * {@code FILLNULL} patterns also match the fields {@code unmapped_fields} loads for a later command or for a union, and
         * {@code ON *} is allowed in a subquery under {@code unmapped_fields="LOAD_ALL"}.
         */
        FILLNULL_LATE_LOADED_COLUMNS(FILLNULL.isEnabled()),

        /**
         * Commands after an {@code INLINE STATS} follow a column filled by an earlier {@code FILLNULL}.
         * See <a href="https://github.com/elastic/elasticsearch/issues/163730">#163730</a>.
         */
        FILLNULL_INLINE_STATS_PASS_THROUGH(FILLNULL.isEnabled()),

        /**
         * {@code FILLNULL} fills an {@code unsigned_long} column with a whole-number value such as {@code 7}, where it used to leave
         * the column unchanged and warn that the value could not be applied; a negative value is still refused.
         * See <a href="https://github.com/elastic/elasticsearch/issues/162987">#162987</a>.
         */
        FILLNULL_WHOLE_NUMBER_INTO_UNSIGNED_LONG(FILLNULL.isEnabled()),

        /**
         * {@code FILLNULL ... ON *} leaves alone every column whose name starts with an underscore, such as {@code _index} or
         * {@code _score}, also after a union of subqueries or a {@code FORK} has turned a metadata column into a plain one. A column
         * that is named is still filled.
         * See <a href="https://github.com/elastic/elasticsearch/issues/165855">#165855</a>.
         */
        FILLNULL_ALL_COLUMNS_SKIPS_UNDERSCORE_COLUMNS(FILLNULL.isEnabled()),

        /**
         * {@code FILLNULL ... ON *} lists an unsupported column, such as one with conflicting types across the queried indices or
         * subqueries, in its warning about the columns it left unchanged. One that is always null, such as a field of a type ES|QL
         * does not support, is still skipped without a warning.
         * See <a href="https://github.com/elastic/elasticsearch/issues/167575">#167575</a>.
         */
        FILLNULL_REPORTS_UNSUPPORTED_COLUMNS(FILLNULL.isEnabled()),

        /**
         * {@code FILLNULL DEFAULT} only advises "provide an explicit value" for a column a value could still fill ({@code datetime},
         * {@code date_nanos}, {@code ip}, {@code version}). A column no value can fill - an unsupported or {@code null}-typed column,
         * a spatial type, a range, a histogram, a counter or {@code aggregate_metric_double} - is reported in a separate warning
         * without that advice. See <a href="https://github.com/elastic/elasticsearch/issues/170261">#170261</a>.
         */
        FILLNULL_DEFAULT_ADVICE_ONLY_WHEN_FILLABLE(FILLNULL.isEnabled()),

        /**
         * {@link org.elasticsearch.xpack.esql.session.IndexResolver} applies {@code -nested} on the
         * field-caps request, so the coordinator never plans nested subfields. Shard extraction
         * and {@code SearchContextStats} treat those fields as absent (constant nulls) instead of
         * loading the nested mapper's native type, which used to crash
         * {@code ValuesSourceReaderOperator.sanityCheckBlock} on cross-index type skew
         * (e.g. nested {@code integer} vs object {@code long}).
         * If ES|QL later supports nested fields, this capability and its tests will need updating.
         * See <a href="https://github.com/elastic/elasticsearch/issues/154011">#154011</a>.
         */
        FIX_NESTED_SUBFIELD_EXTRACTION,

        /**
         * A blank cell in an external CSV/TSV datasource reads as {@code null} on every column whose type was
         * INFERRED, whatever that inferred type is — so the value no longer depends on what the rest of the column
         * happens to hold. The empty string is produced only for a {@code keyword}/{@code text} column of a
         * strictly declared schema ({@code mappings} with {@code dynamic: false}), and setting {@code null_value}
         * to the empty string forces {@code null} there too. Supersedes {@link #EXTERNAL_CSV_EMPTY_STRING_NOT_NULL}.
         * Superseded by {@link #EXTERNAL_CSV_BLANK_CELL_EMPTY_STRING_UNLESS_NULL_TOKEN}, which removes the
         * inferred-vs-declared distinction: a blank string cell reads {@code ""} regardless of schema provenance.
         * No longer referenced by any spec.
         */
        EXTERNAL_CSV_BLANK_CELL_NULL_UNLESS_DECLARED(false),

        /**
         * A blank cell in an external CSV/TSV datasource reads as {@code ""} on a {@code keyword}/{@code text}
         * column and as {@code null} on every other type, identically for inferred and declared reads.
         * The only way to get {@code null} for a blank string cell is to set {@code null_value: ""}.
         * Supersedes {@link #EXTERNAL_CSV_BLANK_CELL_NULL_UNLESS_DECLARED}.
         */
        EXTERNAL_CSV_BLANK_CELL_EMPTY_STRING_UNLESS_NULL_TOKEN,

        /**
         * An external dataset read into {@code integer}, {@code long}, or {@code unsigned_long} accepts only
         * values that are exactly whole numbers. A non-whole decimal ({@code 1.9}) is a value error under
         * {@code error_mode} — it is never rounded ({@code ::integer}/{@code ::long}) or truncated
         * ({@code ::unsigned_long}). Gates csv-spec cases that assert refuse / {@code null_field} for such
         * values, since a pre-change node still returns the coerced whole number.
         */
        EXTERNAL_DATASET_WHOLE_NUMBER_READ_IS_EXACT,

        /**
         * When {@code METADATA} names a column that also exists as a physical file column, the
         * engine-generated metadata value is used and the physical column is dropped, with a warning.
         * Without {@code METADATA}, the physical column is used. {@code METADATA} of a name that is
         * not a metadata column is an {@code Unresolved metadata pattern} error, matching indexed
         * {@code FROM}. Discriminates tests that assert this collision rule, since a pre-change
         * node still answers the file column's value.
         */
        EXTERNAL_SOURCE_METADATA_WINS_OVER_PHYSICAL_COLUMN,

        /**
         * Materialize more aggregate inputs into a synthetic pre-agg eval.
         * This covers two cases that previously failed, namely expressions in an aggregate
         * parameter (e.g. {@code TOP(field, 1, "asc", CONCAT("first", " ", "last")}), and
         * constant fields for aggregates that don't special-case them (e.g. {@code TOP(42, 2, "ASC")}).
         * See <a href="https://github.com/elastic/elasticsearch/issues/158467">#158467</a>
         * and <a href="https://github.com/elastic/elasticsearch/issues/158659">#158659</a>.
         */
        AGGS_MORE_INPUTS_VIA_EVAL,

        /**
         * Bugfixes for edge cases of aggregation functions with multiple input fields. See:
         * <a href="https://github.com/elastic/elasticsearch/issues/158821">#158821</a>,
         * <a href="https://github.com/elastic/elasticsearch/issues/158827">#158827</a>,
         * <a href="https://github.com/elastic/elasticsearch/issues/158918">#158918</a>,
         * <a href="https://github.com/elastic/elasticsearch/issues/159029">#159029</a>,
         * <a href="https://github.com/elastic/elasticsearch/issues/159033">#159033</a>.
         */
        FIX_AGGS_MULTIPLE_INPUT_FIELDS,

        /**
         * Non-strict ({@code dynamic: true}) declared-schema overlay keeps declared columns absent from the inferred
         * schema when the schema is sample-derived (NDJSON, headerless CSV/TSV), instead of rejecting them with
         * "declared columns not found in the source". The reader then looks them up by name and null-fills records that
         * do not carry the field. Gates tests that exercise this behaviour so they are skipped against old coordinators
         * that still throw on sparse declared columns.
         * See <a href="https://github.com/elastic/elasticsearch/pull/159997">#159997</a>.
         */
        FIX_NON_STRICT_OVERLAY_SPARSE_COLS,

        /**
         * Non-strict ({@code dynamic: true}) declared-schema overlay keeps a declared column absent from a
         * <em>complete</em> inferred schema too (Parquet, ORC, headered CSV/TSV), instead of rejecting the dataset with
         * "declared columns not found in the source": the column reads null with the absent-column warning, as under
         * {@code dynamic: false}. Gates tests that exercise this so they are skipped against old coordinators.
         */
        FIX_NON_STRICT_OVERLAY_ABSENT_COLS,

        /**
         * {@code KEEP *} retains a {@code _file.*} column named in the {@code METADATA} clause.
         * Older coordinators omit those columns from star expansion, so a later reference fails
         * verification with {@code Unknown column [_file.*]}. Tests that read the column after
         * {@code KEEP *} gate on this capability.
         */
        EXTERNAL_SOURCE_KEEP_STAR_KEEPS_FILE_METADATA,

        /**
         * Parquet LIKE-family predicates pushed as {@code Pushability.YES} (dropped from FilterExec) now
         * return an empty survivor mask — not the all-survive sentinel — when the predicate column is absent
         * from the per-file predicate block map. Under {@code union_by_name} a file that lacks the column
         * null-fills it above the reader; no pattern matches null, so zero rows must survive. Also fixes a
         * second route: {@code readerForMapping} no longer discards YES conjuncts when the per-file filter
         * adaptation empties the list (e.g. when a co-conjunct references a column widened via a one-way cast).
         */
        EXTERNAL_PARQUET_LIKE_MISSING_COLUMN_REJECTS_ROWS,

        /**
         * Streaming execution on {@code POST /_query?streaming=true&format=ndjson}. That API was removed and
         * {@code POST /_query} now rejects the {@code streaming} parameter, so this capability is disabled and no
         * node advertises it. Streaming is served by {@code POST /_query/stream}, advertised by {@link #STREAMING_V2}.
         * Kept only because capabilities are append-only.
         */
        STREAMING(false),

        /**
         * The external-dataset warning and error texts were rewritten; csv-spec tests that assert them require this so an
         * older coordinator's texts are not asserted.
         */
        EXTERNAL_DATASET_MESSAGES,

        /**
         * Adds a pre-filter below a limited aggregation grouped by a long and other fields.
         */
        TOPN_PREFILTER_LONG,

        /**
         * A GROK typed capture (eg. {@code %{NUMBER:n:int}}) that matches a value it cannot convert
         * (eg. "1.5" as int) now treats the row as a failed match (null values plus a warning) instead
         * of failing the whole query.
         */
        GROK_TYPED_CONVERSION_WARNINGS,

        /**
         * Full-text functions ({@code :}, {@code MATCH}, {@code MATCH_PHRASE}, {@code KNN}) can search fields of a
         * {@code TS} source. Only fields from the right-hand side of a {@code LOOKUP JOIN} are rejected.
         */
        FULL_TEXT_FUNCTIONS_ON_TIME_SERIES_SOURCE,

        /**
         * {@code SORT _score ASC} pushed down to Lucene sorts ascending. Before this fix the pushed-down sort was always
         * descending, so with a {@code LIMIT} smaller than the number of matches Lucene kept the highest-scoring documents.
         */
        FIX_SCORE_SORT_ASC_PUSHDOWN,

        /**
         * {@code _score} on an external relation seeds {@code 0.0} instead of {@code null}, so a runtime {@code MATCH},
         * {@code MATCH_PHRASE} over it adds its per-row score rather than returning {@code null}. Older nodes still
         * answer {@code null}.
         */
        EXTERNAL_SOURCE_SCORE_FIX,

        /** Support named subqueries (CTEs) declared with the {@code LET} prefix clause.
         * A {@code LET} clause binds a subquery plan to a name that can be referenced
         * in the main query as a relation or as an {@code IN} operand.
         */
        NAMED_SUBQUERY_LET,

        /**
         * {@code METADATA _class, _name} on a {@code LET} named subquery referenced in {@code FROM} answers {@code subquery} and the
         * subquery name, instead of {@code null} for both.
         */
        NAMED_SUBQUERY_LET_METADATA_CLASS_AND_NAME,

        /**
         * A {@code LET} named subquery that is declared but never referenced is analyzed like a referenced one and gets a
         * warning, instead of failing the query.
         */
        NAMED_SUBQUERY_LET_UNREFERENCED_WARNING,

        /**
         * {@code DESCRIBE} returns one row per input column with its role, origin, metric type and unit.
         */
        DESCRIBE_COMMAND,

        /**
         * Does the usage information for ESQL contain the datasource failure-reason counters
         * ({@code datasources.queries.failures.by_error_type.*}, {@code datasources.discovery.failures.by_error_type.*},
         * {@code datasources.config.<kind>.changes.rejected.by_reason.*} and
         * {@code datasources.config.<kind>.changes.by_type.*})?
         */
        USAGE_CONTAINS_DATASOURCES_FAILURE_REASONS,

        /**
         * Does the usage information for ESQL contain the datasource per-client query counters
         * ({@code datasources.queries.by_client.<client>})?
         */
        USAGE_CONTAINS_DATASOURCES_CLIENT,

        /**
         * Does the usage information for ESQL contain the datasource per-storage-type and per-format query counters
         * ({@code datasources.queries.by_type.<type>.by_outcome.<outcome>} and
         * {@code datasources.queries.by_format.<format>.by_outcome.<outcome>})?
         */
        USAGE_CONTAINS_DATASOURCES_QUERY_BY_TYPE_FORMAT,

        /**
         * Does the usage information for ESQL contain the per-error-type terminal storage give-up counters
         * ({@code datasources.storage.errors.by_error_type.<error_type>})?
         */
        USAGE_CONTAINS_DATASOURCES_STORAGE_ERROR_TYPES,

        /**
         * Fix for {@code DocumentParser#parseArrayDynamic}: with {@code subobjects:false} and {@code dynamic:false},
         * arrays of objects now correctly walk mapped dotted fields (e.g. {@code "objarr.k"}), consistent
         * with the plain-object path. Previously the array was silently skipped and the values dropped.
         * Fixed in <a href="https://github.com/elastic/elasticsearch/issues/160012">#160012</a>.
         */
        FIX_PARSING_SUBOBJECTS_FALSE_DYNAMIC_FALSE,

        /**
         * A predicate pushed to Lucene on a dotted field (e.g. {@code category.raw} mapped as a {@code keyword}
         * multi-field in one index) matches nothing on shards where the name is only a dynamic sub-key of a
         * {@code flattened} root, consistent with field extraction returning {@code null} there. Previously
         * {@code LIKE}/{@code RLIKE} failed those shards, and {@code ==} and {@code IS NOT NULL} matched rows whose
         * value read as {@code null}.
         * See <a href="https://github.com/elastic/elasticsearch/issues/161383">#161383</a>.
         */
        FIX_FLATTENED_SUBKEY_PUSHDOWN,

        /**
         * A predicate pushed to Lucene on a sub-field of a {@code nested} object (e.g. {@code n.x}, mapped as a plain
         * {@code keyword} in another index) matches nothing on shards where {@code n} is {@code nested}, consistent
         * with field caps and field extraction treating it as missing. Previously, with {@code include_in_root} or
         * {@code include_in_parent}, {@code ==} and {@code IS NOT NULL} matched rows whose value read as {@code null}
         * and {@code IS NULL} missed them.
         */
        FIX_NESTED_SUBFIELD_PUSHDOWN,

        /**
         * PromQL durations can be the difference of two timestamp parameters, such as {@code [?_tend - ?_tstart]}, so an
         * instant query can cover a dashboard's whole time range:
         * <a href="https://github.com/elastic/elasticsearch/issues/161115">#161115</a>
         */
        PROMQL_TIME_RANGE_PARAMS,

        /**
         * A whole number in an external dataset column declared or inferred as {@code date_nanos}, without a
         * {@code format}, is read as epoch milliseconds widened to nanoseconds, matching {@code date} columns. Parquet
         * filter pushdown and TopN pruning scale their bounds the same way. Older nodes read such a number as epoch
         * nanoseconds, so tests that assert the millisecond read require this capability to skip against them.
         */
        EXTERNAL_DATASET_DATE_NANOS_BARE_NUMBER_IS_EPOCH_MILLIS,

        /**
         * A {@code STATS BY} key derived from other external integral keys with {@code +}, {@code -} or unary minus
         * (e.g. {@code EVAL s = emp_no + salary_change.int | STATS ... BY emp_no, salary_change.int, s}) is kept as a
         * grouping and evaluated on the row, so it is {@code null} where an input column holds a list. Older nodes
         * pruned it from the aggregate and recomputed it per group, returning one number per list element. Used to
         * gate the external csv-spec tests asserting the {@code null}, which such nodes still fail.
         */
        FIX_DERIVED_EXTERNAL_GROUPING_MULTIVALUE,

        /**
         * A Parquet column declared {@code date} is read as epoch milliseconds unless the file column itself carries
         * the {@code DATE} annotation, whose values are day counts. Older nodes scaled every physical {@code INT32}
         * by 86,400,000 -- so a {@code uint32} or {@code TIME(MILLIS)} column read as an instant hundreds of years
         * out -- and sent a fixed-width byte array to a 64-bit accessor the column reader does not implement, which
         * threw. Gates the csv-spec cases asserting the epoch-millis read, which such nodes still fail.
         */
        PARQUET_DECLARED_DATETIME_IS_EPOCH_MILLIS_UNLESS_DATE,
        /**
         * A column declared {@code date} over a file column that renders {@code date_nanos} — an annotated
         * {@code TIMESTAMP(MICROS)} or {@code TIMESTAMP(NANOS)} — narrows to epoch millis for any instant
         * a signed epoch-nanosecond long can hold (1677-09-21 to 2262-04-11), including before 1970. Older nodes
         * borrowed {@code date_nanos}' own 1970 floor and failed the read under the default error mode,
         * while the same column read correctly with no declaration at all. Gates the csv-spec case asserting
         * the pre-1970 instant, which such nodes still fail.
         */
        DATASET_DECLARED_DATE_NARROWS_BELOW_THE_EPOCH,
        /**
         * Every element of a Parquet {@code LIST} of {@code uint32} widens unsigned, as a scalar {@code uint32}
         * column's values do. Older nodes sign-extended list elements, so an element at or above 2^31 read negative
         * and a filter on the column's sign dropped exactly the largest values. Gates the csv-spec case asserting the
         * unsigned elements, which such nodes still fail.
         */
        PARQUET_LIST_UINT32_WIDENS_UNSIGNED,
        /**
         * A Parquet {@code TIME} column is read as a temporal column rather than as a number: {@code TIME(MILLIS)}
         * as {@code date} holding the millisecond of day, {@code TIME(MICROS)} and {@code TIME(NANOS)} as
         * {@code date_nanos} holding the nanosecond of day, each rendered as an instant on 1970-01-01. Older nodes
         * reported every unit as {@code long}, so the number a query saw depended on the unit the writer chose and a
         * column declared {@code date} over a sub-millisecond unit read a wrong instant -- 1971 for the microsecond
         * unit, year 3149 for the nanosecond one.
         * Gates the csv-spec cases asserting the temporal read, which such nodes still fail.
         */
        PARQUET_TIME_OF_DAY_IS_A_TEMPORAL_COLUMN,
        /**
         * A {@code TS} aggregation grouping on a non-dimension {@code text} field keeps the {@code text} type in the
         * output. Older nodes returned {@code keyword} (see {@link #TS_PERMIT_TEXT_BECOMING_KEYWORD_WHEN_GROUPED_ON}).
         */
        TS_KEEP_TEXT_TYPE_WHEN_GROUPED_ON,

        /**
         * Reserved view on ML anomaly detection results.
         */
        ML_ANOMALIES,

        /**
         * {@code TS} no longer drops rows that only have values for aggregated inputs that aren't mapped as metrics, such as
         * converted metrics ({@code metric::double}) or values computed in an {@code EVAL}. Older nodes returned {@code null}
         * for these aggregations when another metric was aggregated in the same {@code STATS}.
         */
        FIX_TS_NULL_FILTER_ON_COMPUTED_INPUTS,

        /**
         * TS null filtering follows aliases through null-propagating expressions, such as casts and arithmetic, to the metric
         * fields they read. Converted or computed metrics receive the same null filtering as mapped metric fields.
         */
        TS_NULL_FILTER_THROUGH_EXPRESSIONS,

        /**
         * {@code DEDUP} ignores the synthetic {@code $$<field>$converted_to$<type>} attributes that a conversion pushed into
         * {@code UnionAll} branches leaves in its input. Older nodes rejected such queries when the converted type, e.g.
         * {@code date_range}, cannot be grouped on, even though the column is never part of the output.
         */
        DEDUP_IGNORES_SYNTHETIC_UNION_CONVERSIONS,

        /**
         * {@code DEDUP} rejects a union-type column, one with different types across the indices or subqueries it reads, with the
         * error {@code LIMIT 1 BY} gives for that column. Older nodes left such columns out of the comparison and silently collapsed
         * rows that differed only in them.
         */
        DEDUP_REJECTS_UNION_TYPE_COLUMNS,

        /**
         * Warning, emitted before optimization, when an explicit NULL literal is misused: either the
         * expression always evaluates to NULL, or a NULL in an IN list never matches.
         */
        WARN_NULL_MISUSE,

        /**
         * A {@code _score} predicate after a runtime search ({@code MATCH}, {@code MATCH_PHRASE}, runtime {@code KNN}),
         * in a later {@code WHERE} or combined with it using {@code AND}, sees the score that search contributes, as it
         * does for a search on an indexed field, rather than the score from before it.
         */
        RUNTIME_SCORE_FIX,

        /**
         * A {@code _score} predicate combined using {@code AND} with a search that stays above a {@code LOOKUP JOIN}, a
         * {@code JOIN} on a subquery or an {@code INLINE STATS} grouped by {@code _score}, such as a runtime {@code MATCH}, stays
         * above the join with that search and sees its score, rather than being pushed below the join where it sees the score from
         * before it. Adjacent {@code WHERE}s are combined that way, so the {@code _score} predicate can be in an earlier or a
         * later {@code WHERE} than the search.
         */
        FIX_SCORE_PREDICATE_PUSHED_BELOW_JOIN,

        /**
         * A column declared {@code date} over a Parquet column the file renders {@code date_nanos} decodes straight
         * to milliseconds. The read this widens is {@code TIMESTAMP(MICROS)}: older nodes scaled to nanoseconds
         * first, so a value outside 1677-09-21 .. 2262-04-11 answered {@code null} although {@code date} covers it.
         * Gates the csv-spec cases asserting the wider domain, which such nodes still fail.
         */
        PARQUET_DECLARED_DATE_READS_MICROS_IN_ONE_STEP,

        /**
         * The query-and-tags pushdown of {@code ROUND_TO} (and the {@code DATE_TRUNC} / {@code BUCKET} date histograms
         * rewritten to it) keeps documents without a value in the null bucket when there is a single rounding point.
         * Older nodes tagged the whole main query with the point, so e.g. {@code date_trunc(1 month, field)} returned
         * the bucket value instead of {@code null} for documents missing the field whenever all existing values fell
         * into one bucket.
         */
        FIX_ROUND_TO_PUSHDOWN_SINGLE_POINT_NULL_BUCKET,

        /**
         * Simplify / fix null folding
         */
        FIX_FOLD_NULL,

        /**
         * A {@code _score} predicate that shares an {@code OR} with a search sees the score of the {@code WHERE}'s other
         * searches, whether they are runtime searches or searches on indexed fields that aren't pushed to Lucene, rather
         * than the score from before the {@code WHERE}.
         */
        SCORE_IN_OR_SEES_OTHER_SEARCHES,

        /**
         * Folding a function that returns {@code null} if any argument is {@code null} no longer fails when an
         * argument is a constant expression folding to {@code null}, like {@code CASE} without a match, {@code 1/0}
         * or a typed {@code null}. See <a href="https://github.com/elastic/elasticsearch/issues/162639">#162639</a>.
         */
        FIX_FOLD_NULL_ARGUMENTS,

        /**
         * The {@code Project}s of a chain of {@code LOOKUP JOIN} blocks are hoisted in ONE optimizer pass.
         */
        HOIST_PROJECTS_PAST_LOOKUP_JOINS,

        /**
         * {@code METRICS_INFO} reads which dimension and metric fields each time series has from doc values instead of
         * {@code _source}. For a {@code flattened} dimension it reports the keys listed in {@code time_series_dimensions}
         * rather than every key of the object.
         */
        METRICS_INFO_FIELD_PRESENCE,

        /**
         * Each shard resolves a field the plan reads that some shards may not map to what it holds, and runs a filter pushed to it
         * where it can query that field, or matches every document for the filter to check.
         */
        UNMAPPED_FIELDS_RESOLVED_BY_SHARD,

        /**
         * Loading a field that a pushed down {@code ROUND_TO} (or the {@code DATE_TRUNC} / {@code BUCKET} date histograms rewritten
         * to it) also buckets no longer assumes the source query filtered out the documents without a value. The pushdown runs one
         * query per rounding point plus one for the documents without a value, and older nodes only looked at the first of them.
         * On an index whose doc values read nulls column-at-a-time (such as {@code columnar}) that failed the query, or the whole
         * node when assertions are enabled.
         */
        FIX_NULLS_FILTERED_WITH_QUERY_AND_TAGS_PUSHDOWN,

        /**
         * The implicit {@code @timestamp} of an aggregation, e.g. in {@code rate()} or {@code latest()}, resolves to the
         * {@code @timestamp} of the {@code STATS} input, even when a grouping of the same {@code STATS} is named
         * {@code @timestamp}. Before, {@code STATS rate(x) BY @timestamp = TBUCKET(1 minute)} read the time bucket as the
         * sample timestamp and returned wrong values that changed between runs.
         * See: <a href="https://github.com/elastic/elasticsearch/issues/164599">#164599</a>
         */
        FIX_IMPLICIT_TIMESTAMP_SHADOWED_BY_GROUPING,

        /**
         * Run time-series aggregation single pass on data nodes when possible
         */
        TIME_SERIES_SINGLE_PASS,

        /**
         * {@code COUNT}, {@code PRESENT}, {@code ABSENT} and their {@code *_OVER_TIME} variants accept counter fields, since they only
         * look at whether values exist. In {@code PROMQL}, {@code count_over_time}, {@code present_over_time} and
         * {@code absent_over_time} read a counter as is.
         */
        COUNT_PRESENT_ABSENT_COUNTER_SUPPORT,

        /**
         * {@code column_metadata} reports what {@code DESCRIBE} reports about a column, other than its name and type, as
         * {@code _meta} entries of the same names: {@code role}, {@code field}, {@code origin}, {@code metric_type}, {@code unit},
         * {@code interval}, {@code time_zone} and {@code description}.
         */
        COLUMN_METADATA_DESCRIBE_COLUMNS,

        /**
         * {@code DESCRIBE} reports the {@code original_types} and {@code suggested_cast} of an unsupported column, as the
         * columns of the response do.
         */
        COLUMN_METADATA_DESCRIBE_ORIGINAL_TYPES,

        /**
         * Under {@code unmapped_fields="LOAD_ALL"}, a {@code FROM} subquery branch, or a {@code FORK} branch, that lacks a column which
         * a sibling branch has, with one type in every branch that has it, reads that column from its own {@code _source}, cast to
         * that type, instead of null-filling it. It makes no difference how the sibling got the column: a mapping, an {@code EVAL}, a
         * {@code RENAME} or a union or {@code FORK} nested in it. A branch that drops the column still null-fills it. Only meaningful
         * when {@link #OPTIONAL_FIELDS_LOAD_ALL_SUBQUERIES} and {@link #OPTIONAL_FIELDS_LOAD_ALL_FORK} are available. See
         * <a href="https://github.com/elastic/elasticsearch/issues/162512">#162512</a> and
         * <a href="https://github.com/elastic/elasticsearch/issues/164545">#164545</a>.
         */
        OPTIONAL_FIELDS_LOAD_ALL_SIBLING_COLUMN_FROM_SOURCE,

        /**
         * {@code DESCRIBE} and {@code column_metadata} keep the field semantics and units that merged branches agree on,
         * for views next to indices, {@code FORK} and subqueries.
         */
        COLUMN_METADATA_MERGED_BRANCHES,

        /**
         * {@code DESCRIBE} and {@code column_metadata} report every unit and description of a column whose indices or merged
         * branches disagree on them as a multi-value, and merge the field semantics of branches that read the same field as
         * they merge indices.
         */
        COLUMN_METADATA_LISTED_UNITS,

        /**
         * {@code DESCRIBE} reports {@code role: time} for the {@code @timestamp} column of a dataset and for a time column
         * that is rounded or converted to another date type.
         */
        DESCRIBE_TIME_COLUMNS,

        /**
         * {@code DESCRIBE} reports the {@code interval} and {@code time_zone} of the date buckets with a constant interval.
         */
        DESCRIBE_INTERVAL,

        /**
         * With approximation on, {@code DESCRIBE} reports the columns that approximation adds, with {@code origin: approximation}
         * and the {@code approximation.type} and {@code approximation.column} columns.
         */
        DESCRIBE_APPROXIMATION_COLUMNS,

        /**
         * Fixes a bug in the planner where {@code TS} queries failed with an {@link IllegalStateException} when an aggregation
         * with a filter combined several aggregate functions, such as {@code max(...) - min(...) WHERE ...}.
         */
        FIX_TS_FILTER_ON_EXPRESSION_OF_AGGREGATES,

        /**
         * Fixes a bug in the planner where {@code TS} queries grouping by {@code _tsid}, such as
         * {@code TS k8s METADATA _tsid | STATS BY _tsid}, failed with an {@link IllegalStateException}.
         */
        FIX_TS_STATS_BY_TSID,

        /**
         * A {@code FORK} between the {@code TS} source and the first aggregation is rejected with a clear error. Before, the
         * {@code STATS} failed in the planner with "optimized incorrectly due to missing references [_tsid]".
         * See <a href="https://github.com/elastic/elasticsearch/issues/160269">#160269</a>.
         */
        TS_FORK_BEFORE_STATS_NOT_SUPPORTED,

        /**
         * Fixes a bug in the planner where aggregations over columns produced by earlier {@code STATS}, {@code INLINE STATS},
         * {@code TS_COLLAPSE} or {@code RERANK}, such as {@code MIN(a), MIN(b)} with {@code a} and {@code b} both computed as
         * {@code COUNT(*)} over different rows, were deduplicated and returned the value of one aggregation for both.
         */
        FIX_DEDUPLICATE_AGGS_OVER_AGGREGATE_OUTPUTS,

        /**
         * The {@code INTO} command, which writes a query's rows into an index and returns a summary row of total and created counts.
         */
        INTO_COMMAND(Build.current().isSnapshot()),

        /**
         * Does the usage information for ESQL count datasource/dataset close and open operations
         * ({@code datasources.config.datasources.changes.by_op.opened}, {@code .closed} and the same under
         * {@code datasources.config.datasets}), and have a failure category for queries refused because a dataset is closed
         * ({@code datasources.queries.failures.by_error_type.closed})? Only operations that change the state are counted.
         */
        USAGE_CONTAINS_DATASOURCE_OPEN_CLOSE,

        /**
         * {@code INTO} authorizes its destination before planning, and a destination that does not exist is a 404 instead of being
         * created. Nodes without this create the destination on the first write, so a mixed cluster must not run tests of the new
         * behavior.
         */
        INTO_AUTHORIZES_DESTINATION(Build.current().isSnapshot()),

        /**
         * The {@code collisions} option of {@code INTO} ({@code abort}, {@code keep} or {@code replace}), a {@code _id} column that sets
         * the id of each document, and the summary row {@code total, created, updated, version_conflicts, failures, failure_details}.
         * Nodes without this do not know the option and return fewer columns, so a mixed cluster must not run tests of the new behavior.
         */
        INTO_COLLISIONS(Build.current().isSnapshot()),

        /**
         * Support for {@code ROW} under {@code unmapped_fields="LOAD_ALL"}, alone or as a branch of a subquery next to an index. A
         * {@code ROW} has no {@code _source}, so it adds no unmapped fields and its rows have a null {@code _unmapped_fields}. Only
         * meaningful when {@link #OPTIONAL_FIELDS_LOAD_ALL_V2} is available.
         */
        OPTIONAL_FIELDS_LOAD_ALL_ROW(OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled()),

        /**
         * {@code NESTED_EXPAND} turns one parent row into one row per object of a mapped nested field.
         * Follows {@link EsqlPlugin#NESTED_FEATURE_FLAG}. Later nested capabilities follow this one.
         */
        NESTED_EXPAND(EsqlPlugin.NESTED_FEATURE_FLAG),

        /**
         * The parent of a nested object is a column of an internal nested type in a query that uses {@code NESTED_EXPAND} or
         * {@code NESTED_ANY}. Reading it as a value is an error, and the result shows it as an unsupported column of nulls.
         */
        NESTED_COLLECTION_COLUMN(NESTED_EXPAND.isEnabled()),

        /**
         * {@code NESTED_EXPAND} and {@code NESTED_ANY} read an index's nested collection through its column under any name: an
         * {@code EVAL} copy, a {@code RENAME} or a {@code KEEP} of it. Inside {@code NESTED_ANY} a name under the collection is a
         * field of its nested objects, whatever other columns are called.
         */
        NESTED_COLLECTION_REFERENCE(NESTED_EXPAND.isEnabled()),

        /**
         * A full-text function over a child of {@code NESTED_EXPAND} searches, and scores, the child documents with the mapping of the
         * field, as it does inside {@code NESTED_ANY}. Nodes without this reject it, so a mixed cluster must not run tests of the
         * new behavior.
         */
        NESTED_EXPAND_CHILD_SEARCH(EsqlPlugin.NESTED_FEATURE_FLAG),

        /**
         * {@code NESTED_EXPAND} repeats a runtime field named under its nested path on each child row, and {@code NESTED_ANY}
         * rejects it.
         */
        NESTED_RUNTIME_FIELDS(NESTED_EXPAND.isEnabled()),

        /**
         * The nested type is a type like any other in a query that uses {@code NESTED_EXPAND} or {@code NESTED_ANY}: a name that is
         * nested in some indices and a value in others is a type conflict, and one that is nested in some and an object in others is
         * the collection, with the fields of the object as fields of the parent documents. The fields of the nested objects are
         * resolved as those of an index are.
         */
        NESTED_TYPE_CONFLICTS(NESTED_EXPAND.isEnabled()),

        /**
         * A runtime field named under a nested path is a column of the parent documents, rather than hidden with the nested object's
         * children.
         */
        RUNTIME_FIELDS_UNDER_NESTED_PATH,

        /**
         * A child of a nested object that indices map as {@code date} and {@code date_nanos} reads as {@code date_nanos}, as a field
         * outside a nested object does, for {@code NESTED_EXPAND} and {@code NESTED_ANY}. Nodes without this reject such a child as
         * ambiguous, so a mixed cluster must not run tests of the new behavior.
         */
        NESTED_MIXED_DATE_TYPES(NESTED_EXPAND.isEnabled()),

        /**
         * Streaming execution on {@code POST /_query/stream}: the response streams a columns line, one line
         * per row and a last line (with {@code complete}) as NDJSON as rows are produced.
         * Replaces {@link #STREAMING}: streaming no longer runs on {@code POST /_query}.
         * Also covers the body fields {@code max_rows} and {@code max_bytes}, which end the response early, and
         * {@code store}, of which only {@code none} is accepted.
         * Snapshot-only while the streaming protocol is still changing.
         */
        STREAMING_V2(Build.current().isSnapshot()),

        /** The {@code _score} column merged by a subquery union ({@code FROM (...), (...)}) stays as live score when every
         * branch either asked for {@code METADATA _score} or leaves the column null, so a scoring search after the merge,
         * such as a runtime {@code MATCH}, adds to it instead of being dropped. Rows from a branch without a score stay
         * {@code null} through that search. A branch that computed its own {@code _score} keeps the merged column out
         * of scoring, as it does for a single source.
         */
        FROM_SUBQUERY_MERGE_KEEPS_METADATA_SCORE,

        /**
         * A filter with should clauses still requires one of them when other filters are pushed next to it.
         */
        FIX_DISJUNCTION_COMBINED_WITH_PUSHED_FILTER,

        /**
         * Makes {@code FIRST}, {@code LAST}, {@code EARLIEST} and {@code LATEST} in {@code TS} queries return a real sample of a
         * time series, like outside of {@code TS}. {@code EARLIEST} returned the last value of the time series whose last sample
         * was the earliest. {@code LAST} and {@code LATEST} on histogram fields returned all histograms of the series merged.
         */
        FIX_TS_FIRST_LAST_SAMPLES,

        /**
         * A {@code LOOKUP JOIN} with an {@code ON} expression, after a {@code RENAME} of an unmapped field, under
         * {@code unmapped_fields} {@code "nullify"}, {@code "load"} or {@code "load_all"}, no longer fails with "Found ambiguous
         * reference", whether or not a key of the join is the unmapped field. The rename makes the join resolve inside the rule that
         * handles the unmapped fields, while it still has the parser's left fields, which hold both operands of every comparison, so the
         * operand that the lookup index has was loaded onto the left side as an unmapped field. See
         * <a href="https://github.com/elastic/elasticsearch/issues/165755">#165755</a>.
         */
        LOOKUP_JOIN_EXPRESSION_ON_UNMAPPED_LEFT_KEY,

        /**
         * Under {@code unmapped_fields="load"} or {@code "load_all"}, {@code STATS ... BY x = a, x = unmapped_field} resolves a reference
         * to {@code x} in the aggregates to the last grouping of that name, as it does when every field is mapped. It resolved to the
         * first one when the last was unmapped, and failed with "optimized incorrectly due to missing references". See
         * <a href="https://github.com/elastic/elasticsearch/issues/165753">#165753</a>.
         */
        STATS_SHADOWED_GROUPING_RESOLVES_TO_THE_LAST_WITH_UNMAPPED_FIELDS,

        /**
         * The {@code unmapped_fields} setting is accepted in the request body, under {@code settings.unmapped_fields}, as well as
         * with {@code SET}. See <a href="https://github.com/elastic/elasticsearch/issues/164668">#164668</a>.
         */
        UNMAPPED_FIELDS_IN_REQUEST_BODY,

        /**
         * A CSV or TSV row with fewer fields than the file's width is a row error, like a wider one is, rather
         * than being read with its missing trailing fields as null; the new {@code pad_short_rows} dataset
         * setting asks for the null-padding back, and reports each padded row.
         */
        EXTERNAL_CSV_SHORT_ROW_IS_A_ROW_ERROR,

        /**
         * The fetch phase for {@code TopN}: with the {@code fetch_phase} pragma or the {@code esql.query.fetch_phase.enabled}
         * setting, a query loads the columns it only needs after its {@code TopN} for the rows that survive it. The setting
         * is on by default.
         */
        FETCH_PHASE,

        /**
         * A time-series {@code STATS} grouped by the same dimension twice (e.g. {@code BY cluster, c2 = cluster}) reads
         * the dimension once instead of failing local planning with a duplicate output attribute.
         * https://github.com/elastic/elasticsearch/issues/166793
         */
        FIX_TS_GROUP_BY_SAME_DIMENSION_TWICE,

        /**
         * Under {@code unmapped_fields="load"}, {@code "load_all"} and {@code "nullify"}, a {@code STATS} grouping alias whose definition
         * reads an unmapped field of the same name, as in {@code BY tag = TO_UPPER(tag)}, loads or nullifies that field instead of
         * failing with "Unknown column". So does a bare grouping with the name of an aliased grouping, as in
         * {@code BY tag = TO_UPPER(x), tag}, and a reference outside the {@code STATS}, as in a subquery or a {@code FORK} branch, that has
         * the name of an alias that a {@code STATS} defines.
         * See <a href="https://github.com/elastic/elasticsearch/issues/165752">#165752</a>.
         */
        OPTIONAL_FIELDS_FIX_STATS_GROUPING_ALIAS_OF_UNMAPPED_FIELD,

        /**
         * An {@code INLINE STATS} grouping with the name of a column that its definition reads, as in
         * {@code INLINE STATS ... BY x = LENGTH(x)}, reads that column in the whole command. The grouping was resolved a second time
         * against its own output, which failed when the grouping has another type than the column. And under
         * {@code unmapped_fields="load"}, {@code "load_all"} and {@code "nullify"}, an unmapped field that such a grouping reads is
         * loaded or nullified instead of failing with "Unknown column", as for {@code STATS}.
         */
        INLINE_STATS_FIX_GROUPING_NAMED_LIKE_A_COLUMN_IT_READS,

        /**
         * The ES|QL "Any" controls: the {@code param_any_value} query setting, and the query parameters holding its value, which stand
         * for "no filter on this".
         */
        PARAM_ANY_VALUE,

        /**
         * The type conflict error reports the right number of indices for each type when {@code unmapped_fields="load"} is set and the
         * field is missing from some indices, as it does without that setting.
         * <p>
         * Before, the index names were shortened twice, so the error listed the placeholder {@code ...} as if it were an index and the
         * "and [N] other indices" count was too low. For example, {@code [long] in [..., l1, l2] and [1] other index} instead of
         * {@code [long] in [l1, l2, l3] and [2] other indices}.
         */
        PARTIALLY_UNMAPPED_CONFLICT_INDEX_COUNT,

        /**
         * Conversions of a union type (a field mapped to different types across indices) keep and validate their other arguments.
         * {@code TO_LONG(x, base)} and {@code TO_INTEGER(x, base)} on a field mapped as keyword and text keep the base, instead of
         * failing. The options of {@code TO_IP(x, {...})} are validated, including when {@code x} is converted first, as in
         * {@code x::keyword}. An argument that is invalid for one of the types, or a base that isn't a constant, is a verification
         * error. Older nodes failed with an internal server error, silently dropped these arguments, or reported invalid options
         * without the position of the call.
         */
        UNION_TYPES_CONVERSION_WITH_BASE,

        /**
         * A warning when a query names a new column with a leading {@code _}, e.g. {@code EVAL _x = 1}, and when a view
         * definition that does so is stored. Such names are reserved for internal columns like {@code _index}, {@code _score}
         * or {@code _fork}. Only the test of the warning itself requires this: other tests allow the warning, so they keep
         * running against nodes that don't emit it.
         */
        WARN_UNDERSCORE_COLUMN_NAMES,

        /**
         * The usage information for ESQL has a {@code source_commands} section.
         */
        USAGE_SOURCE_COMMANDS,

        /**
         * The usage information for ESQL breaks {@code FILLNULL} down into {@code fillnull.*} counters: the target form
         * ({@code target.all_columns}, {@code target.pattern}, {@code target.names}), the fill value
         * ({@code value.default}, {@code value.null}, {@code value.literal}), and {@code rejected} for queries the
         * {@code esql.query.max_fillnull_fields} cap turns away.
         */
        USAGE_CONTAINS_FILLNULL_DETAIL,

        /**
         * The usage information for ESQL reports the size of the files found by external-source listing as
         * {@code datasources.discovery.bytes_listed.*}. It was {@code datasources.discovery.bytes_scanned.*}, a name that
         * suggested bytes read: nothing is read to list files, and what a query reads is
         * {@code datasources.storage.bytes_read.total.*}.
         */
        USAGE_CONTAINS_DATASOURCES_DISCOVERY_BYTES_LISTED,

        /**
         * The {@code _score} column merged by {@code FORK} stays as live score, classified from the branches as it is for a
         * subquery union (see {@link #FROM_SUBQUERY_MERGE_KEEPS_METADATA_SCORE}), so a scoring search that stays above the
         * {@code FORK}, such as a runtime {@code MATCH}, adds to it instead of being dropped.
         */
        FORK_MERGE_KEEPS_METADATA_SCORE,

        /**
         * Spatial functions such as {@code ST_ENVELOPE}, {@code ST_XMAX} and {@code ST_SIMPLIFY} read {@code geo_shape} and
         * {@code shape} fields from doc values, at index precision, when the field can be reconstructed from them and the
         * original field is not returned.
         */
        SPATIAL_SHAPE_DOC_VALUES_EXTRACTION,

        /**
         * Fix PromQL {@code timestamp()} over anything but a plain instant selector. Like Prometheus, it returns the evaluation
         * time for each sample of a function, an operator or an aggregation, and the sample's own time for a selector with an
         * {@code offset}. Before, {@code timestamp(rate(x[5m]))} failed or returned one row per step, a series without a sample
         * got a timestamp, {@code timestamp(abs(x))} read the scrape time, and an {@code offset} shifted the result.
         */
        FIX_PROMQL_TIMESTAMP_OVER_FUNCTIONS,

        /**
         * {@code LOOKUP JOIN} on a {@code keyword} key that does not hold its values as terms (a runtime field, an alias,
         * {@code index: false}, a normalizer) matches as a term query does, instead of matching nothing.
         */
        LOOKUP_JOIN_KEYWORD_KEY_WITHOUT_EXACT_TERMS,

        /**
         * Fix INLINE STATS whose aggregations all fold to null dropping left-hand side columns that only exist as aliases.
         * https://github.com/elastic/elasticsearch/issues/161123
         */
        FIX_INLINE_STATS_NULL_AGGS_KEEP_LEFT_COLUMNS(INLINE_STATS.enabled),

        /**
         * Query approximation for time-series queries ({@code TS ... | STATS ...}), by sampling whole time series.
         */
        APPROXIMATION_TIME_SERIES(Build.current().isSnapshot()),

        /**
         * Stops folding a constant collected below a LEFT hash join or a union into the plan above it, where the column takes
         * other values: a PromQL {@code vector(1) or x} filtered on {@code result == 1.0} kept every series of {@code x}.
         */
        FIX_FOLDING_AT_LEFT_JOIN_AND_UNION,

        /**
         * {@code DESCRIBE} describes a dataset column like an index field: a {@code METADATA} column, such as
         * {@code _file.path}, reads no field, and a column's role follows from its type.
         */
        DESCRIBE_DATASET_FIELD_SEMANTICS,

        /**
         * A {@code _tsid} loaded with {@code METADATA _tsid} can only be returned. Passing it to a function or operator, such as
         * {@code COUNT_DISTINCT(_tsid)}, or grouping a {@code STATS} by it fails verification. Before, some of these uses worked and
         * others failed to plan, for example {@code VALUES(_tsid)} with "illegal data type [_tsid]".
         */
        TSID_ONLY_RETURNED,

        /**
         * A scored {@code AND} or {@code OR} adds nothing for a side that has no score for a row, such as a runtime
         * {@code KNN} on a vector whose dimensions differ from the query vector's, instead of failing the query.
         */
        FIX_SCORE_AND_OR_NULL_SIDE,

        /**
         * Merge branch null-fills preserve counter types so {@code FORK} branches lacking a counter column align with the merge output.
         */
        FORK_COUNTER_NULL_FILL,

        /**
         * A filter on {@code METADATA _score} ({@code ==}, {@code !=} or {@code IN}) was pushed to Lucene as a query on a
         * nonexistent {@code _score} field, so the pushed query never reflected the actual scores. A sort on a metadata
         * field other than {@code _score}, next to a pushable {@code EVAL} alias such as {@code ST_DISTANCE}, was pushed as a
         * score sort, which could drop rows when combined with a {@code LIMIT}.
         * See <a href="https://github.com/elastic/elasticsearch/issues/160616">#160616</a>.
         */
        FIX_SCORE_FILTER_PUSHDOWN,

        /**
         * CHANGE_POINT uses the input grouping column even when an output alias shadows it.
         * See <a href="https://github.com/elastic/elasticsearch/issues/148617">#148617</a>.
         */
        FIX_CHANGE_POINT_GROUPING_SHADOW,

        /**
         * {@code FROM} over an index whose mapping has no fields no longer fails on the data node with
         * "optimized incorrectly due to missing references [{@code <no-fields>}]".
         * See https://github.com/elastic/elasticsearch/issues/111545.
         */
        NO_FIELDS_ON_DATA_NODE,

        /**
         * Triple-quoted string literals ({@code """..."""}) may contain raw {@code \r} and {@code \n} characters.
         * See <a href="https://github.com/elastic/esql-planning/issues/3097">esql-planning#3097</a>.
         */
        MULTILINE_TRIPLE_QUOTED_STRINGS,

        /**
         * A scored {@code AND} adds the score of its searches only for the rows where it is true, so a false or null
         * {@code AND} no longer adds a score to a row that an enclosing {@code OR} keeps through its other side.
         */
        FIX_SCORE_AND_OR_FALSE_SIDE,

        /**
         * The {@code <no-fields>} placeholder column is dropped from the result when the query produces other columns,
         * e.g. {@code FROM <index without fields> | EVAL k = 1}.
         * See https://github.com/elastic/elasticsearch/pull/162662.
         */
        DROP_NO_FIELDS_WITH_OTHER_COLUMNS,

        /**
         * {@code STATS} can aggregate the original column after {@code MV_EXPAND} expands a copy of it.
         * See https://github.com/elastic/elasticsearch/issues/170921.
         */
        FIX_STATS_AFTER_MV_EXPAND_POTENTIAL_CYCLE,

        /**
        * A full-text function over a child of {@code NESTED_ANY} or {@code NESTED_EXPAND} is refused where a shard holds the child
        * as another type than its column, such as a {@code long} child that a shard holds as a key of a {@code flattened} field.
        * {@code NESTED_EXPAND} searches a key of a {@code keyword} column, which it refused before. Nodes without this behave
        * differently, so a mixed cluster must not run tests of the new behavior.
        */
        NESTED_SEARCHES_CHILD_OF_COLUMN_TYPE(NESTED_EXPAND.isEnabled()),

        /**
         * {@code TS} {@code STATS} with two groupings of the same name, such as {@code BY pod = TO_UPPER(pod), pod}, keeps the last
         * one with a shadow warning, like a regular {@code STATS}. It used to fail with "optimized incorrectly".
         */
        FIX_TS_STATS_DUPLICATE_GROUPING_NAMES,

        /** Arithmetic comparison rewrites skip typed nulls and list literals. */
        FIX_ARITHMETIC_COMPARISON_LITERALS,

        /**
         * In an approximated query with a {@code FORK}, the {@code INLINE STATS} in a branch and the {@code STATS} in the
         * other branches each get their own sample probability. They used to share the one of the {@code INLINE STATS}.
         * See <a href="https://github.com/elastic/elasticsearch/issues/171624">#171624</a>.
         */
        APPROXIMATION_FIX_FORK_WITH_INLINE_STATS,

        /**
         * A {@code LOOKUP JOIN} over a dataset resolves its lookup index on the local cluster, also when another part of the
         * query, such as an {@code IN} subquery, reads an index. It used to fail with {@code Unknown index}.
         * See <a href="https://github.com/elastic/elasticsearch/issues/171753">#171753</a>.
         */
        FIX_LOOKUP_JOIN_SCOPE_AFTER_DATASET,

        // Last capability should still have a comma for fewer merge conflicts when adding new ones :)
        // This comment prevents the semicolon from being on the previous capability when Spotless formats the file.
        ;

        private final boolean enabled;

        Cap() {
            this.enabled = true;
        };

        Cap(boolean enabled) {
            this.enabled = enabled;
        };

        Cap(FeatureFlag featureFlag) {
            this.enabled = featureFlag.isEnabled();
        }

        public boolean isEnabled() {
            return enabled;
        }

        public String capabilityName() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * Convert a {@link NodeFeature} from {@link EsqlFeatures} into a
     * capability.
     */
    public static String cap(NodeFeature feature) {
        assert feature.id().startsWith("esql.") : "node feature must start with 'esql.' but was " + feature.id();
        return feature.id().substring("esql.".length());
    }

    private final Set<String> capabilities;

    private EsqlCapabilities(Set<String> capabilities) {
        this.capabilities = capabilities;
    }

    public Set<String> capabilities() {
        return capabilities;
    }
}
