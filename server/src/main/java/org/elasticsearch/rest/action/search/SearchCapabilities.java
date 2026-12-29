/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.rest.action.search;

import java.util.HashSet;
import java.util.Set;

/**
 * A {@link Set} of "capabilities" supported by the {@link RestSearchAction}.
 */
public final class SearchCapabilities {

    private SearchCapabilities() {}

    /** Support regex and range match rules in interval queries. */
    private static final String RANGE_REGEX_INTERVAL_QUERY_CAPABILITY = "range_regexp_interval_queries";
    /** Support synthetic source with `bit` type in `dense_vector` field when `index` is set to `false`. */
    private static final String BIT_DENSE_VECTOR_SYNTHETIC_SOURCE_CAPABILITY = "bit_dense_vector_synthetic_source";
    /** Support Byte and Float with Bit dot product. */
    private static final String BYTE_FLOAT_BIT_DOT_PRODUCT_CAPABILITY = "byte_float_bit_dot_product_with_bugfix";
    /** Support float query vectors on byte vectors */
    private static final String BYTE_FLOAT_DOT_PRODUCT_CAPABILITY = "byte_float_dot_product_capability";
    /** Support docvalue_fields parameter for `dense_vector` field. */
    private static final String DENSE_VECTOR_DOCVALUE_FIELDS = "dense_vector_docvalue_fields";
    /** Support transforming rank rrf queries to the corresponding rrf retriever. */
    private static final String TRANSFORM_RANK_RRF_TO_RETRIEVER = "transform_rank_rrf_to_retriever";
    /** Support kql query. */
    private static final String KQL_QUERY_SUPPORTED = "kql_query";
    private static final String KQL_QUERY_BOOLEAN_FIELD_QUERY_SUPPORTED = "kql_query_boolean_field_query";

    /** Support propagating nested retrievers' inner_hits to top-level compound retrievers . */
    private static final String NESTED_RETRIEVER_INNER_HITS_SUPPORT = "nested_retriever_inner_hits_support";
    /** Fixed the math in {@code moving_fn}'s {@code linearWeightedAvg}. */
    private static final String MOVING_FN_RIGHT_MATH = "moving_fn_right_math";
    /** knn query where k defaults to the request size. */
    private static final String K_DEFAULT_TO_SIZE = "k_default_to_size";

    private static final String RANDOM_SAMPLER_WITH_SCORED_SUBAGGS = "random_sampler_with_scored_subaggs";
    private static final String OPTIMIZED_SCALAR_QUANTIZATION_BBQ = "optimized_scalar_quantization_bbq";
    private static final String KNN_QUANTIZED_VECTOR_RESCORE_OVERSAMPLE = "knn_quantized_vector_rescore_oversample";

    private static final String HIGHLIGHT_MAX_ANALYZED_OFFSET_DEFAULT = "highlight_max_analyzed_offset_default";

    /** {@code number_of_fragments} is bounded to reject oversized highlighter allocations. */
    private static final String HIGHLIGHT_NUMBER_OF_FRAGMENTS_BOUNDED = "highlight_number_of_fragments_bounded";

    private static final String INDEX_SELECTOR_SYNTAX = "index_expression_selectors";

    private static final String SIGNIFICANT_TERMS_BACKGROUND_FILTER_AS_SUB = "significant_terms_background_filter_as_sub";
    private static final String SIGNIFICANT_TERMS_ON_NESTED_FIELDS = "significant_terms_on_nested_fields";
    private static final String EXCLUDE_VECTORS_PARAM = "exclude_vectors_param";
    private static final String DENSE_VECTOR_UPDATABLE_BBQ = "dense_vector_updatable_bbq";
    private static final String FIELD_EXISTS_QUERY_FOR_TEXT_FIELDS_NO_INDEX_OR_DV = "field_exists_query_for_text_fields_no_index_or_dv";
    private static final String KNN_FILTER_ON_NESTED_FIELDS_CAPABILITY = "knn_filter_on_nested_fields";
    private static final String BUCKET_SCRIPT_PARENT_MULTI_BUCKET_ERROR = "bucket_script_parent_multi_bucket_error";
    private static final String PIPELINE_AGGS_PARENT_MULTI_BUCKET_ERROR = "pipeline_aggs_parent_multi_bucket_error";
    /** Treat unresolvable bucket_sort paths as missing values controlled by gap_policy instead of NPE'ing. */
    private static final String BUCKET_SORT_NULL_HANDLES_MISSING_BUCKET = "bucket_sort_null_handles_missing_bucket";
    private static final String EXCLUDE_SOURCE_VECTORS_SETTING = "exclude_source_vectors_setting";
    /** Vectors are excluded from {@code _source} whichever layout holds them, and whether it is stored or columnar_stored. */
    private static final String EXCLUDE_SOURCE_VECTORS_ALL_LAYOUTS = "exclude_source_vectors_all_layouts";
    private static final String CLUSTER_STATS_EXTENDED_USAGE = "extended-search-usage-stats";
    private static final String REJECT_INVALID_REVERSE_NESTING = "reject_invalid_reverse_nesting";
    private static final String DENSE_VECTOR_DOCVALUE_FIELDS_FORMAT = "dense_vector_docvalue_fields_format";
    private static final String KNN_QUERY_VECTOR_BASE64 = "knn_query_vector_base64";
    private static final String AGGREGATE_METRIC_DOUBLE_DEFAULTS_TO_AVERAGE = "aggregate_metric_double_defaults_to_average";
    private static final String KNN_RETRIEVER_OPTIONAL_NUM_CANDIDATES = "knn_retriever_optional_num_candidates";
    /** Query types that keyed {@code flattened} subfields do not support are rejected with a 400 instead of a 500. */
    private static final String KEYED_FLATTENED_UNSUPPORTED_QUERIES_BAD_REQUEST = "keyed_flattened_unsupported_queries_bad_request";
    /** Case-insensitive queries on keyed {@code flattened} subfields match their key exactly, and prefix queries run on doc values. */
    private static final String KEYED_FLATTENED_EXACT_KEY_QUERIES = "keyed_flattened_exact_key_queries";
    /** Keyed {@code flattened} subfields answer wildcard, regexp and fuzzy queries. */
    private static final String KEYED_FLATTENED_PATTERN_QUERIES = "keyed_flattened_pattern_queries";
    /** Terms-family aggregations reject an include/exclude regex longer than index.max_regex_length instead of compiling it. */
    private static final String AGGREGATION_INCLUDE_EXCLUDE_REGEX_LENGTH_LIMIT = "aggregation_include_exclude_regex_length_limit";
    /**
     * Terms-family aggregations compile the include/exclude regex on the shard through the charged compiler: one set of
     * flags whether the request was parsed locally or deserialized, each build charged to the request breaker, and the
     * build and the include/exclude product bounded by a work limit.
     */
    private static final String AGGREGATION_INCLUDE_EXCLUDE_REGEX_CHARGED = "aggregation_include_exclude_regex_charged";
    /**
     * The regexp query builds its automaton through the charged compiler, each step reserved on the request breaker before
     * it runs, so a pattern whose build is predicted to exceed the breaker's limit is refused with a circuit breaking
     * exception and nothing stays reserved afterwards.
     */
    private static final String REGEXP_QUERY_CHARGED = "regexp_query_charged";
    /** {@code BinaryDocValuesRangeQuery} descriptions (e.g. in {@code _explanation}) name the queried range field. */
    private static final String RANGE_FIELD_DV_QUERY_DESCRIPTION_HAS_FIELD = "range_field_dv_query_description_has_field";

    /** A text field that indexes no positions answers positional queries from the values it keeps. */
    private static final String POSITIONAL_QUERIES_ON_TEXT_WITHOUT_POSITIONS = "positional_queries_on_text_without_positions";
    /**
     * A {@code terms} aggregation over a field mapped as {@code ip} in one index and {@code keyword} in another is rejected with a
     * 400 when both return buckets, and takes the key format of the indices that return buckets otherwise.
     */
    private static final String TERMS_AGG_IP_KEYWORD_MISMATCH_BAD_REQUEST = "terms_agg_ip_keyword_mismatch_bad_request";
    /** A knn search on a slice-enabled index is rejected unless the request selects the slices to search by name. */
    private static final String KNN_REQUIRES_SLICE_SELECTION = "knn_requires_slice_selection";
    /** The {@code _slice} of a {@code pit} object scopes multi search and the search templates as it does search. */
    private static final String POINT_IN_TIME_SLICE_IN_EVERY_SEARCH = "point_in_time_slice_in_every_search";
    /** Any search of a slice-enabled index is rejected unless the request names the slices to search. */
    private static final String SLICE_REQUIRED_TO_SEARCH = "slice_required_to_search";
    /** A composite aggregation with a non-positive {@code size} is rejected with a 400 instead of failing with an NPE. */
    private static final String COMPOSITE_AGG_REJECTS_NON_POSITIVE_SIZE = "composite_agg_rejects_non_positive_size";
    /** A numeric value script that returns {@code null} treats that value as missing. */
    private static final String NUMERIC_VALUE_SCRIPT_NULL_IS_MISSING = "numeric_value_script_null_is_missing";
    /** Scripts that enumerate or return the {@code doc} or {@code _fields} lookup are rejected with a 400. */
    private static final String DOC_LOOKUP_ENUMERATION_ILLEGAL_ARGUMENT = "doc_lookup_enumeration_illegal_argument";
    /** The response reports failures that are not bound to a shard and did not fail the search in {@code phase_failures}. */
    private static final String SEARCH_PHASE_FAILURES = "search_phase_failures";
    /** A {@code distance_feature} query on a field without doc values is rejected with a 400 instead of a 500. */
    private static final String DISTANCE_FEATURE_NO_DOC_VALUES_BAD_REQUEST = "distance_feature_no_doc_values_bad_request";
    /** The {@code intervals} query supports the {@code between} rule. */
    private static final String INTERVALS_BETWEEN_RULE = "intervals_between_rule";

    public static final Set<String> CAPABILITIES;
    static {
        HashSet<String> capabilities = new HashSet<>();
        capabilities.add(RANGE_REGEX_INTERVAL_QUERY_CAPABILITY);
        capabilities.add(BIT_DENSE_VECTOR_SYNTHETIC_SOURCE_CAPABILITY);
        capabilities.add(BYTE_FLOAT_BIT_DOT_PRODUCT_CAPABILITY);
        capabilities.add(BYTE_FLOAT_DOT_PRODUCT_CAPABILITY);
        capabilities.add(DENSE_VECTOR_DOCVALUE_FIELDS);
        capabilities.add(TRANSFORM_RANK_RRF_TO_RETRIEVER);
        capabilities.add(NESTED_RETRIEVER_INNER_HITS_SUPPORT);
        capabilities.add(RANDOM_SAMPLER_WITH_SCORED_SUBAGGS);
        capabilities.add(OPTIMIZED_SCALAR_QUANTIZATION_BBQ);
        capabilities.add(KNN_QUANTIZED_VECTOR_RESCORE_OVERSAMPLE);
        capabilities.add(MOVING_FN_RIGHT_MATH);
        capabilities.add(K_DEFAULT_TO_SIZE);
        capabilities.add(KQL_QUERY_SUPPORTED);
        capabilities.add(KQL_QUERY_BOOLEAN_FIELD_QUERY_SUPPORTED);
        capabilities.add(HIGHLIGHT_MAX_ANALYZED_OFFSET_DEFAULT);
        capabilities.add(HIGHLIGHT_NUMBER_OF_FRAGMENTS_BOUNDED);
        capabilities.add(INDEX_SELECTOR_SYNTAX);
        capabilities.add(SIGNIFICANT_TERMS_BACKGROUND_FILTER_AS_SUB);
        capabilities.add(SIGNIFICANT_TERMS_ON_NESTED_FIELDS);
        capabilities.add(EXCLUDE_VECTORS_PARAM);
        capabilities.add(DENSE_VECTOR_UPDATABLE_BBQ);
        capabilities.add(FIELD_EXISTS_QUERY_FOR_TEXT_FIELDS_NO_INDEX_OR_DV);
        capabilities.add(KNN_FILTER_ON_NESTED_FIELDS_CAPABILITY);
        capabilities.add(BUCKET_SCRIPT_PARENT_MULTI_BUCKET_ERROR);
        capabilities.add(PIPELINE_AGGS_PARENT_MULTI_BUCKET_ERROR);
        capabilities.add(BUCKET_SORT_NULL_HANDLES_MISSING_BUCKET);
        capabilities.add(EXCLUDE_SOURCE_VECTORS_SETTING);
        capabilities.add(EXCLUDE_SOURCE_VECTORS_ALL_LAYOUTS);
        capabilities.add(CLUSTER_STATS_EXTENDED_USAGE);
        capabilities.add(REJECT_INVALID_REVERSE_NESTING);
        capabilities.add(DENSE_VECTOR_DOCVALUE_FIELDS_FORMAT);
        capabilities.add(KNN_QUERY_VECTOR_BASE64);
        capabilities.add(AGGREGATE_METRIC_DOUBLE_DEFAULTS_TO_AVERAGE);
        capabilities.add(KNN_RETRIEVER_OPTIONAL_NUM_CANDIDATES);
        capabilities.add(KEYED_FLATTENED_UNSUPPORTED_QUERIES_BAD_REQUEST);
        capabilities.add(KEYED_FLATTENED_EXACT_KEY_QUERIES);
        capabilities.add(KEYED_FLATTENED_PATTERN_QUERIES);
        capabilities.add(AGGREGATION_INCLUDE_EXCLUDE_REGEX_LENGTH_LIMIT);
        capabilities.add(AGGREGATION_INCLUDE_EXCLUDE_REGEX_CHARGED);
        capabilities.add(REGEXP_QUERY_CHARGED);
        capabilities.add(POSITIONAL_QUERIES_ON_TEXT_WITHOUT_POSITIONS);
        capabilities.add(RANGE_FIELD_DV_QUERY_DESCRIPTION_HAS_FIELD);
        capabilities.add(TERMS_AGG_IP_KEYWORD_MISMATCH_BAD_REQUEST);
        capabilities.add(KNN_REQUIRES_SLICE_SELECTION);
        capabilities.add(POINT_IN_TIME_SLICE_IN_EVERY_SEARCH);
        capabilities.add(SLICE_REQUIRED_TO_SEARCH);
        capabilities.add(COMPOSITE_AGG_REJECTS_NON_POSITIVE_SIZE);
        capabilities.add(NUMERIC_VALUE_SCRIPT_NULL_IS_MISSING);
        capabilities.add(DOC_LOOKUP_ENUMERATION_ILLEGAL_ARGUMENT);
        capabilities.add(SEARCH_PHASE_FAILURES);
        capabilities.add(DISTANCE_FEATURE_NO_DOC_VALUES_BAD_REQUEST);
        capabilities.add(INTERVALS_BETWEEN_RULE);
        CAPABILITIES = Set.copyOf(capabilities);
    }
}
