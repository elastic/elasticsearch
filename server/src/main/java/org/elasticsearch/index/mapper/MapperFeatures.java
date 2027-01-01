/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.features.FeatureSpecification;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.mapper.vectors.DenseVectorAutoCalibrate;

import java.util.HashSet;
import java.util.Set;

/**
 * Spec for mapper-related features.
 */
public class MapperFeatures implements FeatureSpecification {

    // Features moved from their source mapper classes: declarations live here so that
    // all mapper NodeFeatures are registered in one place.
    public static final NodeFeature DATE_RANGE_INDEXING_FIX = new NodeFeature("mapper.range.date_range_indexing_fix");
    public static final NodeFeature DONT_EXPAND_DOTS_IN_IGNORED_SOURCE = new NodeFeature("mapper.ignored_source.dont_expand_dots");
    public static final NodeFeature IGNORED_SOURCE_AS_TOP_LEVEL_METADATA_ARRAY_FIELD = new NodeFeature(
        "mapper.ignored_source_as_top_level_metadata_array_field"
    );
    public static final NodeFeature ALWAYS_STORE_OBJECT_ARRAYS_IN_NESTED_OBJECTS = new NodeFeature(
        "mapper.ignored_source.always_store_object_arrays_in_nested"
    );
    public static final NodeFeature REMOVE_SYNTHETIC_SOURCE_ONLY_VALIDATION = new NodeFeature(
        "mapper.source.remove_synthetic_source_only_validation"
    );
    public static final NodeFeature SOURCE_MODE_FROM_INDEX_SETTING = new NodeFeature("mapper.source.mode_from_index_setting");
    public static final NodeFeature SYNTHETIC_RECOVERY_SOURCE = new NodeFeature("mapper.synthetic_recovery_source");
    public static final NodeFeature LOGSDB_DEFAULT_IGNORE_DYNAMIC_BEYOND_LIMIT = new NodeFeature(
        "mapper.logsdb_default_ignore_dynamic_beyond_limit"
    );
    public static final NodeFeature FIX_PARSING_SUBOBJECTS_FALSE_DYNAMIC_FALSE = new NodeFeature(
        "mapper.fix_parsing_subobjects_false_dynamic_false"
    );
    public static final NodeFeature SUBOBJECTS_FALSE_MAPPING_UPDATE_FIX = new NodeFeature("mapper.subobjects_false_mapping_update_fix");
    public static final NodeFeature INVALID_DATE_FIX = new NodeFeature("mapper.range.invalid_date_fix");
    public static final NodeFeature RANGE_DOCVALUE_FIELDS_FIX = new NodeFeature("mapper.range.docvalue_fields_fix");
    public static final NodeFeature ROUTING_AS_DOC_VALUES = new NodeFeature("mapper.routing_as_doc_values");
    public static final NodeFeature ROUTING_AS_DOC_VALUES_BY_DEFAULT = new NodeFeature("mapper.routing_as_doc_values_by_default");
    public static final NodeFeature ID_FIELD_MODE_MAPPING_ATTRIBUTE = new NodeFeature("mapper.id_field.mode_mapping_attribute");
    public static final NodeFeature ID_FIELD_BLOOM_FILTER_MAPPING_ATTRIBUTE = new NodeFeature(
        "mapper.id_field.bloom_filter_mapping_attribute"
    );
    public static final NodeFeature FLATTENED_MAPPED_SUBFIELDS_FEATURE = new NodeFeature("mapper.flattened.mapped_subfields");
    public static final NodeFeature FLATTENED_PASSTHROUGH_FEATURE = new NodeFeature("mapper.flattened.passthrough");
    public static final NodeFeature FLATTENED_COLUMNAR_DOCUMENT_ORDER = new NodeFeature("mapper.flattened.columnar_document_order");
    public static final NodeFeature RESCORE_VECTOR_QUANTIZED_VECTOR_MAPPING = new NodeFeature("mapper.dense_vector.rescore_vector");
    public static final NodeFeature RESCORE_ZERO_VECTOR_QUANTIZED_VECTOR_MAPPING = new NodeFeature(
        "mapper.dense_vector.rescore_zero_vector"
    );
    public static final NodeFeature USE_DEFAULT_OVERSAMPLE_VALUE_FOR_BBQ = new NodeFeature(
        "mapper.dense_vector.default_oversample_value_for_bbq"
    );
    public static final NodeFeature SPARSE_VECTOR_INDEX_OPTIONS_FEATURE = new NodeFeature("sparse_vector.index_options_supported");

    public static final NodeFeature CONSTANT_KEYWORD_SYNTHETIC_SOURCE_WRITE_FIX = new NodeFeature(
        "mapper.constant_keyword.synthetic_source_write_fix"
    );

    public static final NodeFeature COUNTED_KEYWORD_SYNTHETIC_SOURCE_NATIVE_SUPPORT = new NodeFeature(
        "mapper.counted_keyword.synthetic_source_native_support"
    );

    public static final NodeFeature TSDB_NESTED_FIELD_SUPPORT = new NodeFeature("mapper.tsdb_nested_field_support");
    public static final NodeFeature META_FETCH_FIELDS_ERROR_CODE_CHANGED = new NodeFeature("meta_fetch_fields_error_code_changed");
    public static final NodeFeature SPARSE_VECTOR_STORE_SUPPORT = new NodeFeature("mapper.sparse_vector.store_support");
    public static final NodeFeature SORT_FIELDS_CHECK_FOR_NESTED_OBJECT_FIX = new NodeFeature("mapper.nested.sorting_fields_check_fix");
    public static final NodeFeature DYNAMIC_HANDLING_IN_COPY_TO = new NodeFeature("mapper.copy_to.dynamic_handling");
    public static final NodeFeature DOC_VALUES_SKIPPER = new NodeFeature("mapper.doc_values_skipper");
    public static final NodeFeature MATCH_ONLY_TEXT_BLOCK_LOADER_FIX = new NodeFeature("mapper.match_only_text_block_loader_fix");
    public static final NodeFeature MATCH_ONLY_TEXT_DOC_VALUES_PREFIX_WILDCARD_REGEXP = new NodeFeature(
        "mapper.match_only_text.doc_values_prefix_wildcard_regexp"
    );

    public static final NodeFeature UKNOWN_FIELD_MAPPING_UPDATE_ERROR_MESSAGE = new NodeFeature(
        "mapper.unknown_field_mapping_update_error_message"
    );
    public static final NodeFeature NPE_ON_DIMS_UPDATE_FIX = new NodeFeature("mapper.npe_on_dims_update_fix");
    public static final NodeFeature IVF_FORMAT_CLUSTER_FEATURE = new NodeFeature("mapper.ivf_format_cluster_feature");
    public static final NodeFeature IVF_NESTED_SUPPORT = new NodeFeature("mapper.ivf_nested_support");
    public static final NodeFeature BBQ_DISK_SUPPORT = new NodeFeature("mapper.bbq_disk_support");
    public static final NodeFeature BBQ_DISK_BYTE_SUPPORT = new NodeFeature("mapper.bbq_disk_byte_support");
    public static final NodeFeature ASH_QUANTIZATION_TYPE_SUPPORT = new NodeFeature("mapper.ash_quantization_type_support");
    public static final NodeFeature DISK_BBQ_STABLE_FORMAT_SELECTION = new NodeFeature("mapper.disk_bbq_stable_format_selection");
    public static final NodeFeature SEARCH_LOAD_PER_SHARD = new NodeFeature("mapper.search_load_per_shard");
    public static final NodeFeature PATTERN_TEXT = new NodeFeature("mapper.patterned_text");
    public static final NodeFeature IGNORED_SOURCE_FIELDS_PER_ENTRY = new NodeFeature("mapper.ignored_source_fields_per_entry");
    public static final NodeFeature MULTI_FIELD_UNICODE_OPTIMISATION_FIX = new NodeFeature("mapper.multi_field.unicode_optimisation_fix");
    public static final NodeFeature PATTERN_TEXT_RENAME = new NodeFeature("mapper.pattern_text_rename");
    public static final NodeFeature DISKBBQ_ON_DISK_RESCORING = new NodeFeature("mapper.vectors.diskbbq_on_disk_rescoring");
    public static final NodeFeature PROVIDE_INDEX_SORT_SETTING_DEFAULTS = new NodeFeature("mapper.provide_index_sort_setting_defaults");
    public static final NodeFeature INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_FIELD_NAME_LIMIT = new NodeFeature(
        "mapper.ignore_dynamic_field_names_beyond_limit"
    );
    public static final NodeFeature MAPPING_LIMIT_CHECKS_AT_PARSE_TIME = new NodeFeature("mapper.mapping_limit_checks_at_parse_time");
    public static final NodeFeature EXCLUDE_VECTORS_DOCVALUE_BUGFIX = new NodeFeature("mapper.exclude_vectors_docvalue_bugfix");
    public static final NodeFeature BASE64_DENSE_VECTORS = new NodeFeature("mapper.base64_dense_vectors");
    public static final NodeFeature GENERIC_VECTOR_FORMAT = new NodeFeature("mapper.vectors.generic_vector_format");
    public static final NodeFeature FIX_DENSE_VECTOR_WRONG_FIELDS = new NodeFeature("mapper.fix_dense_vector_wrong_fields");
    public static final NodeFeature BBQ_DISK_STATS_SUPPORT = new NodeFeature("mapper.bbq_disk_stats_support");
    public static final NodeFeature SKIPPERS_ON_UNINDEXED_FIELDS = new NodeFeature("mapper.skippers_on_unindexed_fields");
    public static final NodeFeature STORED_FIELDS_SPEC_MERGE_BUG = new NodeFeature("mapper.stored_fields_spec_merge_bug");
    public static final NodeFeature EXPONENTIAL_HISTOGRAM_TYPE = new NodeFeature("mapper.exponential_histogram_type");
    public static final NodeFeature STORE_HIGH_CARDINALITY_KEYWORDS_IN_BINARY_DOC_VALUES = new NodeFeature(
        "mapper.keyword.store_high_cardinality_in_binary_doc_values"
    );
    public static final NodeFeature HIGH_CARDINALITY_LENGTH_FUNCTION_FUSE_TO_LOAD = new NodeFeature(
        "mapper.keyword.high_cardinality_length_function_fuse_to_load"
    );
    public static final NodeFeature MV_MIN_FUNCTION_FUSE_TO_LOAD = new NodeFeature("mapper.keyword.mv_min_function_fuse_to_load");
    public static final NodeFeature MV_MAX_FUNCTION_FUSE_TO_LOAD = new NodeFeature("mapper.keyword.mv_max_function_fuse_to_load");
    public static final NodeFeature TDIGEST_TYPE = new NodeFeature("mapper.tdigest_type");
    public static final NodeFeature TEXT_FIELD_DOC_VALUES = new NodeFeature("mapper.text.doc_values");
    public static final NodeFeature TEXT_FIELD_DOC_VALUES_WITHOUT_FEATURE_FLAG = new NodeFeature(
        "mapper.text.doc_values_without_feature_flag"
    );
    public static final NodeFeature TEXT_FIELD_DOC_VALUES_PREFIX_WILDCARD_REGEXP = new NodeFeature(
        "mapper.text.doc_values_prefix_wildcard_regexp"
    );
    public static final NodeFeature DENSE_VECTOR_DYNAMIC_TEMPLATE_DOTTED_FIELD_FIX = new NodeFeature(
        "mapper.dense_vector.dynamic_template_dotted_field_fix"
    );
    public static final NodeFeature DOC_VALUES_MULTI_VALUE = new NodeFeature("mapper.doc_values.multi_value");
    public static final NodeFeature DOC_VALUES_MULTI_VALUE_ENFORCEMENT = new NodeFeature("mapper.doc_values.multi_value_enforcement");
    public static final NodeFeature DOC_VALUES_MULTI_VALUE_RENAME = new NodeFeature("mapper.doc_values.multi_value_rename");
    public static final NodeFeature DOC_VALUES_MULTI_VALUE_INDEX_SETTING = new NodeFeature("mapper.doc_values.multi_value_index_setting");
    public static final NodeFeature DOC_VALUES_MULTI_VALUE_FALSE_ALIAS = new NodeFeature("mapper.doc_values.multi_value_false_alias");
    public static final NodeFeature DOC_VALUES_EXTENDED_FORM_ONLY_IN_COLUMNAR = new NodeFeature(
        "mapper.doc_values.extended_form_only_in_columnar"
    );
    public static final NodeFeature DOC_VALUES_NULLABILITY = new NodeFeature("mapper.doc_values.nullability");
    public static final NodeFeature DOC_VALUES_UPDATABLE = new NodeFeature("mapper.doc_values.updatable");
    public static final NodeFeature DOC_VALUES_ON_FAILURE = new NodeFeature("mapper.doc_values.on_failure");
    public static final NodeFeature DOC_VALUES_TOP_LEVEL_ATTRIBUTES = new NodeFeature("mapper.doc_values.top_level_attributes");
    public static final NodeFeature COLUMNAR_BARE_NULL_IS_ABSENCE = new NodeFeature("mapper.columnar.bare_null_is_absence");
    public static final NodeFeature FLATTENED_COLUMNAR_ROOT_VALUES = new NodeFeature("mapper.flattened.columnar_root_values");
    public static final NodeFeature DENSE_VECTOR_DYNAMIC_TEMPLATE_NESTED_OBJECT_FIX = new NodeFeature(
        "mapper.dense_vector.dynamic_template_nested_object_fix"
    );
    public static final NodeFeature ARRAY_OBJECTS_LIMIT = new NodeFeature("mapper.array_objects_limit");
    public static final NodeFeature ES940_DISK_BBQ = new NodeFeature("mapper.es940_disk_bbq");
    public static final NodeFeature IP_MAPPER_CARDINALITY_OPTION = new NodeFeature("mapper.ip.doc_values_cardinality_option");
    public static final NodeFeature IGNORED_VALUES_STORED_IN_BINARY_DV = new NodeFeature("mapper.doc_values.ignored_values_in_binary_dv");
    public static final NodeFeature KEYWORD_NORMALIZER_SKIP_STORE_SETTING = new NodeFeature("mapper.keyword.normalizer_skip_store_setting");
    public static final NodeFeature KEYWORD_MULTI_FIELDS_NOT_STORED_WHEN_IGNORED = new NodeFeature(
        "mapper.keyword.multi_fields_not_stored_when_ignored"
    );
    public static final NodeFeature ANALYZER_WRAPPER_RELOADABLE_SEARCH_ANALYZER = new NodeFeature(
        "mapper.analyzer-wrapper.reloadable_search_analyzer"
    );
    public static final NodeFeature STORE_NOT_ALLOWED_IN_COLUMNAR_INDEX_MODE = new NodeFeature("mapper.columnar.store_not_allowed");
    public static final NodeFeature KEYWORD_DV_CASE_INSENSITIVE_REGEXP = new NodeFeature(
        "mapper.keyword.doc_values_case_insensitive_regexp"
    );
    public static final NodeFeature COLUMNAR_REJECTS_RUNTIME_DYNAMIC = new NodeFeature("mapper.columnar_rejects_runtime_dynamic");
    public static final NodeFeature COLUMNAR_ACCEPTS_SUBOBJECTS_FALSE = new NodeFeature("mapper.columnar.accepts_subobjects_false");
    public static final NodeFeature COLUMNAR_REJECTS_UNREACHABLE_DOTTED_FIELD = new NodeFeature(
        "mapper.columnar.rejects_unreachable_dotted_field"
    );
    public static final NodeFeature COLUMNAR_MAINTAIN_ARRAY_ORDER = new NodeFeature("mapper.columnar.maintain_array_order");
    public static final NodeFeature KEYWORD_COLUMNAR_DEFAULT_HIGH_CARDINALITY = new NodeFeature(
        "mapper.keyword.columnar_default_high_cardinality"
    );
    public static final NodeFeature TEXT_FIELDS_ENABLE_DOC_VALUES_BY_DEFAULT_IN_COLUMNAR_MODE = new NodeFeature(
        "mapper.text_fields.enable_doc_values_by_default_in_columnar_mode"
    );
    public static final NodeFeature COLUMNAR_MAINTAIN_ARRAY_ORDER_IP_TEXT = new NodeFeature("mapper.columnar.maintain_array_order_ip_text");
    public static final NodeFeature COLUMNAR_INLINE_ARRAY_ORDER_BINARY_DOC_VALUES = new NodeFeature(
        "mapper.columnar.inline_array_order_binary_doc_values"
    );
    public static final NodeFeature COLUMNAR_IP_INLINE_ARRAY_ORDER_BINARY_DOC_VALUES = new NodeFeature(
        "mapper.columnar.ip_inline_array_order_binary_doc_values"
    );
    public static final NodeFeature COLUMNAR_IP_PAYLOAD_DOC_VALUES = new NodeFeature("mapper.columnar.ip_payload_doc_values");
    public static final NodeFeature COLUMNAR_DROPS_DYNAMIC_FALSE_FIELDS = new NodeFeature("mapper.columnar.drops_dynamic_false_fields");
    public static final NodeFeature COLUMNAR_IGNORES_DYNAMIC_FALSE = new NodeFeature("mapper.columnar.ignores_dynamic_false");
    public static final NodeFeature COLUMNAR_IGNORES_ENABLED_FALSE = new NodeFeature("mapper.columnar.ignores_enabled_false");
    public static final NodeFeature COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT = new NodeFeature("mapper.columnar.ignores_dynamic_beyond_limit");
    public static final NodeFeature COLUMNAR_SUPPORTS_SHAPE_FIELDS = new NodeFeature("mapper.columnar.supports_shape_fields");
    public static final NodeFeature COLUMNAR_IGNORE_ABOVE_NO_OP = new NodeFeature("mapper.columnar.ignore_above_no_op");
    public static final NodeFeature COLUMNAR_DOC_VALUES_NO_OP = new NodeFeature("mapper.columnar.doc_values_no_op");
    public static final NodeFeature COLUMNAR_DOC_VALUES_NO_OP_ALL_MAPPERS = new NodeFeature("mapper.columnar.doc_values_no_op_all_mappers");
    public static final NodeFeature COLUMNAR_ROUTING_DOC_VALUES_NO_OP = new NodeFeature("mapper.columnar.routing_doc_values_no_op");
    public static final NodeFeature COLUMNAR_STORED_SOURCE_FILTER_FIX = new NodeFeature("mapper.columnar_stored.source_filter_fix");
    public static final NodeFeature COLUMNAR_STORED_SOURCE_FLS_FIX = new NodeFeature("mapper.columnar_stored.source_fls_fix");
    public static final NodeFeature TEMPLATE_INDEX_MODE_VALIDATION_FIX = new NodeFeature("mapper.template_index_mode_validation_fix");
    public static final NodeFeature TEXT_SEARCH_WITHOUT_TERMS = new NodeFeature("mapper.text.search_without_terms");
    public static final NodeFeature TSDB_METRIC_TEMPORALITY_SUPPORT = new NodeFeature("mapper.tsdb.metric_temporality_support");
    /**
     * The node knows the {@code index.time_series.tsid_prefixed_dimensions} index setting. Templates that set it must not be installed
     * until all nodes have this feature, since a node that does not know the setting cannot create indices from such templates.
     */
    public static final NodeFeature TSDB_TSID_PREFIXED_DIMENSIONS = new NodeFeature("mapper.tsdb.tsid_prefixed_dimensions");
    public static final NodeFeature COMBINE_DYNAMIC_MAPPING_UPDATES = new NodeFeature("mapper.combine_dynamic_updates");
    public static final NodeFeature DUPLICATE_DYNAMIC_TEMPLATE_NAMES_WARNING = new NodeFeature(
        "mapper.dynamic_template.warn_on_duplicate_names"
    );
    public static final NodeFeature PUT_MAPPING_NO_TYPES_CHECK = new NodeFeature("indices.put_mapping.no_types_check");
    public static final NodeFeature DENSE_VECTOR_ON_DISK_MERGE = new NodeFeature("mapper.vectors.on_disk_merge");
    public static final NodeFeature DENSE_VECTOR_ON_DISK_RESCORE_DEFAULT_TRUE = new NodeFeature(
        "mapper.vectors.on_disk_rescore_default_true"
    );
    public static final NodeFeature DENSE_VECTOR_UNIFIED_VALUE_FORMATS = new NodeFeature("mapper.dense_vector.unified_value_formats");
    public static final NodeFeature FIX_SORTED_NUMERIC_WITH_OFFSETS_EMPTY_ARRAY = new NodeFeature(
        "mapper.fix_sorted_numeric_with_offsets_empty_array"
    );
    public static final NodeFeature MULTI_VALUED_BINARY_INDEX_SORT_SPARSE_FIX = new NodeFeature(
        "mapper.multi_valued_binary_index_sort_sparse_fix"
    );
    public static final NodeFeature BBQ_DISK_UPDATABLE_AUTO_CALIBRATE = new NodeFeature(
        "mapper.dense_vector.bbq_disk.updatable_auto_calibrate"
    );
    /**
     * Arrays whose encoded offsets exceed the sorted doc values limit are stored in {@code _ignored_source} instead of failing
     * the document.
     */
    public static final NodeFeature OVERSIZED_ARRAY_OFFSETS_IGNORED_SOURCE_FALLBACK = new NodeFeature(
        "mapper.oversized_array_offsets_ignored_source_fallback"
    );
    public static final NodeFeature EXCLUDE_SOURCE_VECTORS_FROM_IGNORED_SOURCE = new NodeFeature(
        "mapper.exclude_source_vectors_from_ignored_source"
    );
    public static final NodeFeature DENSE_VECTOR_ENCODED_VECTOR_REQUIRES_DIMS = new NodeFeature(
        "mapper.dense_vector.encoded_vector_requires_dims"
    );
    /**
     * A component template without {@code index.mode} is accepted if its mappings are valid in either the standard or the columnar mode.
     */
    public static final NodeFeature COMPONENT_TEMPLATE_COLUMNAR_FALLBACK_VALIDATION = new NodeFeature(
        "mapper.component_template.columnar_fallback_validation"
    );
    /** A {@code regexp} query on a {@code wildcard} field reads {@code ~} as complement instead of failing. */
    public static final NodeFeature WILDCARD_REGEXP_COMPLEMENT_FIX = new NodeFeature("mapper.wildcard.regexp_complement_fix");

    @Override
    public Set<NodeFeature> getFeatures() {
        return Set.of(
            TSDB_METRIC_TEMPORALITY_SUPPORT,
            TSDB_TSID_PREFIXED_DIMENSIONS,
            DenseVectorAutoCalibrate.AUTO_CALIBRATE_PROFILES,
            COMBINE_DYNAMIC_MAPPING_UPDATES,
            BBQ_DISK_UPDATABLE_AUTO_CALIBRATE,
            ID_FIELD_BLOOM_FILTER_MAPPING_ATTRIBUTE
        );
    }

    @Override
    public Set<NodeFeature> getTestFeatures() {
<<<<<<< HEAD
        Set<NodeFeature> features = new HashSet<>(
            Set.of(
                TEXT_SEARCH_WITHOUT_TERMS,
                DATE_RANGE_INDEXING_FIX,
                DONT_EXPAND_DOTS_IN_IGNORED_SOURCE,
                REMOVE_SYNTHETIC_SOURCE_ONLY_VALIDATION,
                SOURCE_MODE_FROM_INDEX_SETTING,
                IGNORED_SOURCE_AS_TOP_LEVEL_METADATA_ARRAY_FIELD,
                ALWAYS_STORE_OBJECT_ARRAYS_IN_NESTED_OBJECTS,
                LOGSDB_DEFAULT_IGNORE_DYNAMIC_BEYOND_LIMIT,
                FIX_PARSING_SUBOBJECTS_FALSE_DYNAMIC_FALSE,
                CONSTANT_KEYWORD_SYNTHETIC_SOURCE_WRITE_FIX,
                META_FETCH_FIELDS_ERROR_CODE_CHANGED,
                SPARSE_VECTOR_STORE_SUPPORT,
                COUNTED_KEYWORD_SYNTHETIC_SOURCE_NATIVE_SUPPORT,
                SORT_FIELDS_CHECK_FOR_NESTED_OBJECT_FIX,
                DYNAMIC_HANDLING_IN_COPY_TO,
                TSDB_NESTED_FIELD_SUPPORT,
                SYNTHETIC_RECOVERY_SOURCE,
                SUBOBJECTS_FALSE_MAPPING_UPDATE_FIX,
                UKNOWN_FIELD_MAPPING_UPDATE_ERROR_MESSAGE,
                DOC_VALUES_SKIPPER,
                RESCORE_VECTOR_QUANTIZED_VECTOR_MAPPING,
                INVALID_DATE_FIX,
                NPE_ON_DIMS_UPDATE_FIX,
                RESCORE_ZERO_VECTOR_QUANTIZED_VECTOR_MAPPING,
                USE_DEFAULT_OVERSAMPLE_VALUE_FOR_BBQ,
                IVF_FORMAT_CLUSTER_FEATURE,
                IVF_NESTED_SUPPORT,
                BBQ_DISK_SUPPORT,
                SEARCH_LOAD_PER_SHARD,
                SPARSE_VECTOR_INDEX_OPTIONS_FEATURE,
                PATTERN_TEXT,
                IGNORED_SOURCE_FIELDS_PER_ENTRY,
                MULTI_FIELD_UNICODE_OPTIMISATION_FIX,
                MATCH_ONLY_TEXT_BLOCK_LOADER_FIX,
                MATCH_ONLY_TEXT_DOC_VALUES_PREFIX_WILDCARD_REGEXP,
                PATTERN_TEXT_RENAME,
                DISKBBQ_ON_DISK_RESCORING,
                DENSE_VECTOR_ON_DISK_MERGE,
                DENSE_VECTOR_ON_DISK_RESCORE_DEFAULT_TRUE,
                PROVIDE_INDEX_SORT_SETTING_DEFAULTS,
                INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_FIELD_NAME_LIMIT,
                EXCLUDE_VECTORS_DOCVALUE_BUGFIX,
                BASE64_DENSE_VECTORS,
                FIX_DENSE_VECTOR_WRONG_FIELDS,
                BBQ_DISK_STATS_SUPPORT,
                SKIPPERS_ON_UNINDEXED_FIELDS,
                STORED_FIELDS_SPEC_MERGE_BUG,
                GENERIC_VECTOR_FORMAT,
                EXPONENTIAL_HISTOGRAM_TYPE,
                STORE_HIGH_CARDINALITY_KEYWORDS_IN_BINARY_DOC_VALUES,
                HIGH_CARDINALITY_LENGTH_FUNCTION_FUSE_TO_LOAD,
                MV_MIN_FUNCTION_FUSE_TO_LOAD,
                MV_MAX_FUNCTION_FUSE_TO_LOAD,
                TDIGEST_TYPE,
                TEXT_FIELD_DOC_VALUES,
                TEXT_FIELD_DOC_VALUES_PREFIX_WILDCARD_REGEXP,
                DENSE_VECTOR_DYNAMIC_TEMPLATE_DOTTED_FIELD_FIX,
                DOC_VALUES_MULTI_VALUE,
                DOC_VALUES_MULTI_VALUE_ENFORCEMENT,
                DOC_VALUES_MULTI_VALUE_RENAME,
                DENSE_VECTOR_DYNAMIC_TEMPLATE_NESTED_OBJECT_FIX,
                FLATTENED_MAPPED_SUBFIELDS_FEATURE,
                FLATTENED_COLUMNAR_DOCUMENT_ORDER,
                ARRAY_OBJECTS_LIMIT,
                ES940_DISK_BBQ,
                FLATTENED_PASSTHROUGH_FEATURE,
                IGNORED_VALUES_STORED_IN_BINARY_DV,
                IP_MAPPER_CARDINALITY_OPTION,
                KEYWORD_NORMALIZER_SKIP_STORE_SETTING,
                KEYWORD_MULTI_FIELDS_NOT_STORED_WHEN_IGNORED,
                ANALYZER_WRAPPER_RELOADABLE_SEARCH_ANALYZER,
                ROUTING_AS_DOC_VALUES,
                ID_FIELD_MODE_MAPPING_ATTRIBUTE,
                ROUTING_AS_DOC_VALUES_BY_DEFAULT,
                STORE_NOT_ALLOWED_IN_COLUMNAR_INDEX_MODE,
                KEYWORD_DV_CASE_INSENSITIVE_REGEXP,
                COLUMNAR_MAINTAIN_ARRAY_ORDER,
                COLUMNAR_REJECTS_RUNTIME_DYNAMIC,
                COLUMNAR_ACCEPTS_SUBOBJECTS_FALSE,
                COLUMNAR_REJECTS_UNREACHABLE_DOTTED_FIELD,
                KEYWORD_COLUMNAR_DEFAULT_HIGH_CARDINALITY,
                TEXT_FIELDS_ENABLE_DOC_VALUES_BY_DEFAULT_IN_COLUMNAR_MODE,
                COLUMNAR_MAINTAIN_ARRAY_ORDER_IP_TEXT,
                COLUMNAR_INLINE_ARRAY_ORDER_BINARY_DOC_VALUES,
                COLUMNAR_IP_INLINE_ARRAY_ORDER_BINARY_DOC_VALUES,
                COLUMNAR_IP_PAYLOAD_DOC_VALUES,
                COLUMNAR_DROPS_DYNAMIC_FALSE_FIELDS,
                COLUMNAR_IGNORES_DYNAMIC_FALSE,
                COLUMNAR_IGNORES_ENABLED_FALSE,
                COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT,
                COLUMNAR_SUPPORTS_SHAPE_FIELDS,
                COLUMNAR_IGNORE_ABOVE_NO_OP,
                COLUMNAR_DOC_VALUES_NO_OP,
                COLUMNAR_DOC_VALUES_NO_OP_ALL_MAPPERS,
                COLUMNAR_ROUTING_DOC_VALUES_NO_OP,
                COLUMNAR_STORED_SOURCE_FILTER_FIX,
                COLUMNAR_STORED_SOURCE_FLS_FIX,
                TEMPLATE_INDEX_MODE_VALIDATION_FIX,
                DOC_VALUES_MULTI_VALUE_INDEX_SETTING,
                DOC_VALUES_MULTI_VALUE_FALSE_ALIAS,
                DOC_VALUES_EXTENDED_FORM_ONLY_IN_COLUMNAR,
                DOC_VALUES_NULLABILITY,
                DUPLICATE_DYNAMIC_TEMPLATE_NAMES_WARNING,
                BBQ_DISK_BYTE_SUPPORT,
                ASH_QUANTIZATION_TYPE_SUPPORT,
                DOC_VALUES_ON_FAILURE,
                DOC_VALUES_TOP_LEVEL_ATTRIBUTES,
                COLUMNAR_BARE_NULL_IS_ABSENCE,
                FLATTENED_COLUMNAR_ROOT_VALUES,
                DISK_BBQ_STABLE_FORMAT_SELECTION,
                PUT_MAPPING_NO_TYPES_CHECK,
                MAPPING_LIMIT_CHECKS_AT_PARSE_TIME,
                DENSE_VECTOR_UNIFIED_VALUE_FORMATS,
                FIX_SORTED_NUMERIC_WITH_OFFSETS_EMPTY_ARRAY,
                MULTI_VALUED_BINARY_INDEX_SORT_SPARSE_FIX,
                RANGE_DOCVALUE_FIELDS_FIX,
                TEXT_FIELD_DOC_VALUES_WITHOUT_FEATURE_FLAG,
                OVERSIZED_ARRAY_OFFSETS_IGNORED_SOURCE_FALLBACK,
                EXCLUDE_SOURCE_VECTORS_FROM_IGNORED_SOURCE,
                DENSE_VECTOR_ENCODED_VECTOR_REQUIRES_DIMS,
                COMPONENT_TEMPLATE_COLUMNAR_FALLBACK_VALIDATION
            )
=======
        return Set.of(
            TEXT_SEARCH_WITHOUT_TERMS,
            DATE_RANGE_INDEXING_FIX,
            DONT_EXPAND_DOTS_IN_IGNORED_SOURCE,
            REMOVE_SYNTHETIC_SOURCE_ONLY_VALIDATION,
            SOURCE_MODE_FROM_INDEX_SETTING,
            IGNORED_SOURCE_AS_TOP_LEVEL_METADATA_ARRAY_FIELD,
            ALWAYS_STORE_OBJECT_ARRAYS_IN_NESTED_OBJECTS,
            LOGSDB_DEFAULT_IGNORE_DYNAMIC_BEYOND_LIMIT,
            FIX_PARSING_SUBOBJECTS_FALSE_DYNAMIC_FALSE,
            CONSTANT_KEYWORD_SYNTHETIC_SOURCE_WRITE_FIX,
            META_FETCH_FIELDS_ERROR_CODE_CHANGED,
            SPARSE_VECTOR_STORE_SUPPORT,
            COUNTED_KEYWORD_SYNTHETIC_SOURCE_NATIVE_SUPPORT,
            SORT_FIELDS_CHECK_FOR_NESTED_OBJECT_FIX,
            DYNAMIC_HANDLING_IN_COPY_TO,
            TSDB_NESTED_FIELD_SUPPORT,
            SYNTHETIC_RECOVERY_SOURCE,
            SUBOBJECTS_FALSE_MAPPING_UPDATE_FIX,
            UKNOWN_FIELD_MAPPING_UPDATE_ERROR_MESSAGE,
            DOC_VALUES_SKIPPER,
            RESCORE_VECTOR_QUANTIZED_VECTOR_MAPPING,
            INVALID_DATE_FIX,
            NPE_ON_DIMS_UPDATE_FIX,
            RESCORE_ZERO_VECTOR_QUANTIZED_VECTOR_MAPPING,
            USE_DEFAULT_OVERSAMPLE_VALUE_FOR_BBQ,
            IVF_FORMAT_CLUSTER_FEATURE,
            IVF_NESTED_SUPPORT,
            BBQ_DISK_SUPPORT,
            SEARCH_LOAD_PER_SHARD,
            SPARSE_VECTOR_INDEX_OPTIONS_FEATURE,
            PATTERN_TEXT,
            IGNORED_SOURCE_FIELDS_PER_ENTRY,
            MULTI_FIELD_UNICODE_OPTIMISATION_FIX,
            MATCH_ONLY_TEXT_BLOCK_LOADER_FIX,
            MATCH_ONLY_TEXT_DOC_VALUES_PREFIX_WILDCARD_REGEXP,
            PATTERN_TEXT_RENAME,
            DISKBBQ_ON_DISK_RESCORING,
            DENSE_VECTOR_ON_DISK_MERGE,
            PROVIDE_INDEX_SORT_SETTING_DEFAULTS,
            INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_FIELD_NAME_LIMIT,
            EXCLUDE_VECTORS_DOCVALUE_BUGFIX,
            BASE64_DENSE_VECTORS,
            FIX_DENSE_VECTOR_WRONG_FIELDS,
            BBQ_DISK_STATS_SUPPORT,
            SKIPPERS_ON_UNINDEXED_FIELDS,
            STORED_FIELDS_SPEC_MERGE_BUG,
            GENERIC_VECTOR_FORMAT,
            EXPONENTIAL_HISTOGRAM_TYPE,
            STORE_HIGH_CARDINALITY_KEYWORDS_IN_BINARY_DOC_VALUES,
            HIGH_CARDINALITY_LENGTH_FUNCTION_FUSE_TO_LOAD,
            MV_MIN_FUNCTION_FUSE_TO_LOAD,
            MV_MAX_FUNCTION_FUSE_TO_LOAD,
            TDIGEST_TYPE,
            TEXT_FIELD_DOC_VALUES,
            TEXT_FIELD_DOC_VALUES_PREFIX_WILDCARD_REGEXP,
            DENSE_VECTOR_DYNAMIC_TEMPLATE_DOTTED_FIELD_FIX,
            DOC_VALUES_MULTI_VALUE,
            DOC_VALUES_MULTI_VALUE_ENFORCEMENT,
            DOC_VALUES_MULTI_VALUE_RENAME,
            DENSE_VECTOR_DYNAMIC_TEMPLATE_NESTED_OBJECT_FIX,
            FLATTENED_MAPPED_SUBFIELDS_FEATURE,
            FLATTENED_COLUMNAR_DOCUMENT_ORDER,
            ARRAY_OBJECTS_LIMIT,
            ES940_DISK_BBQ,
            FLATTENED_PASSTHROUGH_FEATURE,
            IGNORED_VALUES_STORED_IN_BINARY_DV,
            IP_MAPPER_CARDINALITY_OPTION,
            KEYWORD_NORMALIZER_SKIP_STORE_SETTING,
            KEYWORD_MULTI_FIELDS_NOT_STORED_WHEN_IGNORED,
            ANALYZER_WRAPPER_RELOADABLE_SEARCH_ANALYZER,
            ROUTING_AS_DOC_VALUES,
            ID_FIELD_MODE_MAPPING_ATTRIBUTE,
            ROUTING_AS_DOC_VALUES_BY_DEFAULT,
            STORE_NOT_ALLOWED_IN_COLUMNAR_INDEX_MODE,
            KEYWORD_DV_CASE_INSENSITIVE_REGEXP,
            COLUMNAR_MAINTAIN_ARRAY_ORDER,
            COLUMNAR_REJECTS_RUNTIME_DYNAMIC,
            COLUMNAR_ACCEPTS_SUBOBJECTS_FALSE,
            COLUMNAR_REJECTS_UNREACHABLE_DOTTED_FIELD,
            KEYWORD_COLUMNAR_DEFAULT_HIGH_CARDINALITY,
            TEXT_FIELDS_ENABLE_DOC_VALUES_BY_DEFAULT_IN_COLUMNAR_MODE,
            COLUMNAR_MAINTAIN_ARRAY_ORDER_IP_TEXT,
            COLUMNAR_INLINE_ARRAY_ORDER_BINARY_DOC_VALUES,
            COLUMNAR_IP_INLINE_ARRAY_ORDER_BINARY_DOC_VALUES,
            COLUMNAR_IP_PAYLOAD_DOC_VALUES,
            COLUMNAR_DROPS_DYNAMIC_FALSE_FIELDS,
            COLUMNAR_IGNORES_DYNAMIC_FALSE,
            COLUMNAR_IGNORES_ENABLED_FALSE,
            COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT,
            COLUMNAR_SUPPORTS_SHAPE_FIELDS,
            COLUMNAR_IGNORE_ABOVE_NO_OP,
            COLUMNAR_DOC_VALUES_NO_OP,
            COLUMNAR_DOC_VALUES_NO_OP_ALL_MAPPERS,
            COLUMNAR_ROUTING_DOC_VALUES_NO_OP,
            COLUMNAR_STORED_SOURCE_FILTER_FIX,
            COLUMNAR_STORED_SOURCE_FLS_FIX,
            TEMPLATE_INDEX_MODE_VALIDATION_FIX,
            DOC_VALUES_MULTI_VALUE_INDEX_SETTING,
            DOC_VALUES_MULTI_VALUE_FALSE_ALIAS,
            DOC_VALUES_EXTENDED_FORM_ONLY_IN_COLUMNAR,
            DOC_VALUES_NULLABILITY,
            DUPLICATE_DYNAMIC_TEMPLATE_NAMES_WARNING,
            BBQ_DISK_BYTE_SUPPORT,
            ASH_QUANTIZATION_TYPE_SUPPORT,
            DOC_VALUES_ON_FAILURE,
            DOC_VALUES_TOP_LEVEL_ATTRIBUTES,
            COLUMNAR_BARE_NULL_IS_ABSENCE,
            FLATTENED_COLUMNAR_ROOT_VALUES,
            DISK_BBQ_STABLE_FORMAT_SELECTION,
            PUT_MAPPING_NO_TYPES_CHECK,
            MAPPING_LIMIT_CHECKS_AT_PARSE_TIME,
            DENSE_VECTOR_UNIFIED_VALUE_FORMATS,
            FIX_SORTED_NUMERIC_WITH_OFFSETS_EMPTY_ARRAY,
            MULTI_VALUED_BINARY_INDEX_SORT_SPARSE_FIX,
            RANGE_DOCVALUE_FIELDS_FIX,
            TEXT_FIELD_DOC_VALUES_WITHOUT_FEATURE_FLAG,
            OVERSIZED_ARRAY_OFFSETS_IGNORED_SOURCE_FALLBACK,
            EXCLUDE_SOURCE_VECTORS_FROM_IGNORED_SOURCE,
            DENSE_VECTOR_ENCODED_VECTOR_REQUIRES_DIMS,
            COMPONENT_TEMPLATE_COLUMNAR_FALLBACK_VALIDATION,
            WILDCARD_REGEXP_COMPLEMENT_FIX
>>>>>>> 88844f8e813bf6973d20b82788258ab8bbdbddcf
        );
        // Only advertise the capability the node will actually accept: the mapping parameter is itself gated by this flag.
        if (FieldMapper.DOC_VALUES_UPDATABLE_FEATURE_FLAG.isEnabled()) {
            features.add(DOC_VALUES_UPDATABLE);
        }
        return features;
    }
}
