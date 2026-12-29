/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.telemetry.metric;

import org.elasticsearch.action.search.SearchRequestAttributesExtractor;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.telemetry.metric.MetricAttributeSchema.Attribute;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class MetricAttributeSchemaTests extends ESTestCase {

    private static final MetricAttributeSchema SCHEMA = MetricAttributeSchema.of(
        "test",
        Attribute.of("es_color", List.of("red", "blue")),
        Attribute.flag("es_flag")
    );

    public void testDeclaredAttributesAreKept() {
        Map<String, Object> attributes = new HashMap<>(Map.of("es_color", "red", "es_flag", true));
        assertThat(SCHEMA.check(attributes), sameInstance(attributes));
        assertThat(SCHEMA.check(Map.of("es_color", MetricAttributeSchema.OTHER)), equalTo(Map.of("es_color", MetricAttributeSchema.OTHER)));
    }

    public void testUndeclaredValueIsOther() {
        Map<String, Object> attributes = Map.of("es_color", "green", "es_flag", true);
        assertThat(SCHEMA.check(attributes), equalTo(Map.of("es_color", MetricAttributeSchema.OTHER, "es_flag", true)));
    }

    public void testUndeclaredAttributeFails() {
        expectThrows(AssertionError.class, () -> SCHEMA.check(Map.of("es_shape", "round")));
    }

    public void testSeries() {
        // each attribute is one of its values, other, or absent
        assertThat(SCHEMA.series(), equalTo(4L * 3L));
        assertThat(SCHEMA.with("more", Attribute.bool("es_bool")).series(), equalTo(4L * 3L * 4L));
    }

    /**
     * Each attribute multiplies the series every node exports for each search metric. Changing these sets changes the cost of the
     * search metrics across the fleet.
     */
    public void testSearchAttributes() {
        Set<String> request = Set.of(
            SearchRequestAttributesExtractor.TARGET_ATTRIBUTE,
            SearchRequestAttributesExtractor.SORT_ATTRIBUTE,
            SearchRequestAttributesExtractor.QUERY_TYPE_ATTRIBUTE,
            SearchRequestAttributesExtractor.PIT_SCROLL_ATTRIBUTE,
            SearchRequestAttributesExtractor.KNN_ATTRIBUTE,
            SearchRequestAttributesExtractor.TIME_RANGE_FILTER_FIELD_ATTRIBUTE,
            SearchRequestAttributesExtractor.TIME_RANGE_FILTER_FROM_ATTRIBUTE
        );
        assertThat(SearchRequestAttributesExtractor.SEARCH_ATTRIBUTES.names(), equalTo(request));
        assertThat(
            SearchRequestAttributesExtractor.SHARD_ATTRIBUTES.names(),
            equalTo(union(request, Set.of(SearchRequestAttributesExtractor.SYSTEM_THREAD_ATTRIBUTE_NAME)))
        );
        assertThat(
            SearchResponseMetrics.RESPONSE_COUNT_ATTRIBUTES.names(),
            equalTo(union(request, Set.of(SearchResponseMetrics.RESPONSE_COUNT_TOTAL_STATUS_ATTRIBUTE_NAME)))
        );
    }

    private static Set<String> union(Set<String> a, Set<String> b) {
        var union = new HashSet<>(a);
        union.addAll(b);
        return union;
    }
}
