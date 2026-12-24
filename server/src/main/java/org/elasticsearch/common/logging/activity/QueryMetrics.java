/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.common.logging.activity;

import org.elasticsearch.action.search.SearchRequestAttributesExtractor;
import org.elasticsearch.action.search.TimeRangeBucket;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.telemetry.metric.MetricAttributeSchema;
import org.elasticsearch.telemetry.metric.MetricAttributeSchema.Attribute;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * The metrics of queries of any language, so that they can be compared. The query sink of each language records into them, with the
 * attributes of its own metrics: the ones declared in {@link #ATTRIBUTES} are kept, so a new shared attribute only needs to be declared
 * here and supplied under the same name by each language.
 */
public final class QueryMetrics {

    /** The number of queries, by outcome. */
    public static final String QUERY_TOTAL = "es.query.total";
    /** The took time of the queries that returned results; cancelled ones are left out, as they would bias the tail low. */
    public static final String QUERY_DURATION = "es.query.duration.histogram";

    public static final String LANGUAGE_ATTRIBUTE = "es_query_language";
    public static final String OUTCOME_ATTRIBUTE = "es_query_outcome";
    /** The age of the start of the time range the query filters on, shared with the search and ES|QL metrics. */
    public static final String TIME_RANGE_ATTRIBUTE = SearchRequestAttributesExtractor.TIME_RANGE_FILTER_FROM_ATTRIBUTE;

    /** How a query ended. */
    public enum Outcome {
        SUCCESS,
        FAILED,
        CANCELLED
    }

    public static final MetricAttributeSchema ATTRIBUTES = MetricAttributeSchema.of(
        "es.query",
        Attribute.of(LANGUAGE_ATTRIBUTE, List.of("dsl", "esql", "promql")),
        Attribute.of(OUTCOME_ATTRIBUTE, Outcome.class),
        Attribute.of(TIME_RANGE_ATTRIBUTE, Arrays.stream(TimeRangeBucket.values()).map(TimeRangeBucket::label).toList())
    );

    /** Bucket boundaries of {@link #QUERY_DURATION} in milliseconds, from 1 ms to 10 minutes. */
    private static final List<Long> DURATION_BUCKETS = List.of(
        1L,
        5L,
        10L,
        25L,
        50L,
        100L,
        250L,
        500L,
        1_000L,
        2_500L,
        5_000L,
        10_000L,
        30_000L,
        60_000L,
        120_000L,
        300_000L,
        600_000L
    );

    private final LongCounter total;
    private final LongHistogram duration;

    public QueryMetrics(MeterRegistry meterRegistry) {
        this.total = meterRegistry.registerLongCounter(QUERY_TOTAL, "The number of queries, of any language", "count");
        this.duration = meterRegistry.registerLongHistogram(
            QUERY_DURATION,
            "The took time of queries, of any language, that returned results",
            "millis",
            DURATION_BUCKETS
        );
    }

    /**
     * Records a query that completed.
     *
     * @param context the completed query
     * @param languageAttributes the attributes that the language of the query records its own metrics with
     */
    public void record(QueryCaptureContext context, Map<String, Object> languageAttributes, Outcome outcome, TimeValue took) {
        Map<String, Object> recorded = new HashMap<>();
        for (String name : ATTRIBUTES.names()) {
            Object value = languageAttributes.get(name);
            if (value != null) {
                recorded.put(name, value);
            }
        }
        recorded.put(LANGUAGE_ATTRIBUTE, context.getType());
        if (outcome == Outcome.SUCCESS) {
            duration.record(took.millis(), ATTRIBUTES.check(recorded));
        }
        recorded.put(OUTCOME_ATTRIBUTE, outcome.name().toLowerCase(Locale.ROOT));
        total.incrementBy(1, ATTRIBUTES.check(recorded));
    }
}
