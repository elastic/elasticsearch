/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.rest.action.admin.indices;

import org.elasticsearch.index.IndexSortParser;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;

import java.util.HashSet;
import java.util.Set;

/**
 * A {@link Set} of "capabilities" supported by the {@link RestCreateIndexAction}.
 */
public class CreateIndexCapabilities {

    /**
     * Support for using the 'logs' index mode.
     */
    private static final String LOGSDB_INDEX_MODE_CAPABILITY = "logsdb_index_mode";

    /**
     * Support lookup index mode
     */
    private static final String LOOKUP_INDEX_MODE_CAPABILITY = "lookup_index_mode";

    /**
     * Support for columnar and logsdb_columnar index modes.
     */
    private static final String COLUMNAR_INDEX_MODES_CAPABILITY = "columnar_index_modes";

    /**
     * Support vectordb_document index mode
     */
    private static final String VECTORDB_DOCUMENT_INDEX_MODE_CAPABILITY = "vectordb_document_index_mode";

    /**
     * Support vectordb_columnar index mode
     */
    private static final String VECTORDB_COLUMNAR_INDEX_MODE_CAPABILITY = "vectordb_columnar_index_mode";

    private static final String NESTED_DENSE_VECTOR_SYNTHETIC_TEST = "nested_dense_vector_synthetic_test";

    private static final String POORLY_FORMATTED_BAD_REQUEST = "poorly_formatted_bad_request";

    private static final String HUNSPELL_DICT_400 = "hunspell_dict_400";

    private static final String DISABLE_SEQUENCE_NUMBERS_CAPABILITY = "disable_sequence_numbers";

    private static final String REJECT_RUNTIME_FIELD_SHADOWING_SORT_FIELD = "reject_runtime_field_shadowing_sort_field";

    /**
     * Support for slice-enabled indices ({@code index.slice.enabled}). Advertised only when the feature flag is on, so
     * yaml tests can gate on it and skip on builds where slice indexing is unavailable.
     */
    private static final String SLICE_INDEXING_CAPABILITY = "slice_indexing";

    /**
     * Support for the {@code index.sort} expression setting, which needs the {@link IndexSortParser} of the ES|QL plugin.
     */
    private static final String INDEX_SORT_EXPRESSION_CAPABILITY = "index_sort_expression";

    /**
     * Support for computed keys in {@code index.sort}, which ES|QL parses and validates. Older nodes advertise
     * {@link #INDEX_SORT_EXPRESSION_CAPABILITY} with a parser that only sorts on fields.
     */
    private static final String INDEX_SORT_ESQL_CAPABILITY = "index_sort_esql";

    /**
     * Support for {@code doc_values.on_failure=ignore}. Always advertised now that the feature is no longer behind a flag; kept so
     * mixed-version yaml tests still skip against older nodes where the capability was not yet advertised.
     */
    private static final String DOC_VALUES_ON_FAILURE_CAPABILITY = "doc_values_on_failure";

    /**
     * Support for root {@code dynamic:flattened}, which absorbs unmapped fields into the {@code _unmapped} sink of strict columnar indices.
     * Advertised only when the feature flag is on, so yaml tests can gate on it and skip on builds where the sink is unavailable. Replaces
     * {@code flattened_unmapped_fields}, which older nodes advertise without accepting {@code dynamic: flattened}.
     */
    private static final String DYNAMIC_FLATTENED_CAPABILITY = "dynamic_flattened";

    /**
     * Strictly columnar indices drop their null array elements, so yaml tests can gate on it and skip on older nodes that still keep them.
     */
    private static final String COLUMNAR_DROPS_NULL_ELEMENTS_CAPABILITY = "columnar_drops_null_elements";

    /**
     * Strictly columnar indices keep the ranges of a range field in source order with duplicates, so tests can gate on it and skip on
     * older nodes that still sort and deduplicate them.
     */
    private static final String COLUMNAR_RANGE_ARRAY_ORDER_CAPABILITY = "columnar_range_array_order";

    private static final Set<String> CAPABILITIES;

    static {
        var caps = new HashSet<>(
            Set.of(
                LOGSDB_INDEX_MODE_CAPABILITY,
                LOOKUP_INDEX_MODE_CAPABILITY,
                NESTED_DENSE_VECTOR_SYNTHETIC_TEST,
                POORLY_FORMATTED_BAD_REQUEST,
                HUNSPELL_DICT_400,
                DISABLE_SEQUENCE_NUMBERS_CAPABILITY,
                REJECT_RUNTIME_FIELD_SHADOWING_SORT_FIELD
            )
        );
        caps.add(COLUMNAR_INDEX_MODES_CAPABILITY);
        caps.add(VECTORDB_DOCUMENT_INDEX_MODE_CAPABILITY);
        caps.add(DOC_VALUES_ON_FAILURE_CAPABILITY);
        caps.add(VECTORDB_COLUMNAR_INDEX_MODE_CAPABILITY);
        caps.add(COLUMNAR_DROPS_NULL_ELEMENTS_CAPABILITY);
        caps.add(COLUMNAR_RANGE_ARRAY_ORDER_CAPABILITY);
        caps.add(SLICE_INDEXING_CAPABILITY);
        if (FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled()) {
            caps.add(DYNAMIC_FLATTENED_CAPABILITY);
        }
        CAPABILITIES = Set.copyOf(caps);
    }

    public static Set<String> capabilities() {
        if (IndexSortParser.get() == null) {
            return CAPABILITIES;
        }
        Set<String> caps = new HashSet<>(CAPABILITIES);
        caps.add(INDEX_SORT_EXPRESSION_CAPABILITY);
        caps.add(INDEX_SORT_ESQL_CAPABILITY);
        return Set.copyOf(caps);
    }
}
