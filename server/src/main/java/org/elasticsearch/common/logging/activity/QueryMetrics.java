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
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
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
 * The metrics of Query DSL, ES|QL and PromQL queries, so that they can be compared. The query sink of each language records into them
 * with the attributes of its own metrics, and only the ones declared in {@link #ATTRIBUTES} are kept. A new shared attribute is declared
 * here and supplied under the same name by each language. The Kibana context is the one of the query log, and only on the cost counters.
 * <p>
 * EQL and SQL are not recorded, but the searches they run are counted as {@code dsl}, and so are the child searches of a search, such as
 * those of a compound retriever. A search has no time range if it failed before its indices were resolved, or if its response is
 * merged from remote clusters.
 */
public final class QueryMetrics {

    /** The number of queries, by outcome. */
    public static final String QUERY_TOTAL = "es.query.total";
    /** The took time of the queries that returned results; cancelled ones are left out, as they would bias the tail low. */
    public static final String QUERY_DURATION = "es.query.duration.histogram";

    /** The search load of the queries, in nanoseconds. */
    public static final String QUERY_LOAD_TIME = "es.query.load.time.total";
    /** The search CPU time of the queries, in nanoseconds. */
    public static final String QUERY_CPU_TIME = "es.query.cpu.time.total";
    /** The time the queries waited for a search thread, in nanoseconds. */
    public static final String QUERY_WAIT_TIME = "es.query.wait.time.total";

    public static final String LANGUAGE_ATTRIBUTE = "es_query_language";
    public static final String OUTCOME_ATTRIBUTE = "es_query_outcome";
    /** The age of the start of the time range the query filters on, shared with the search and ES|QL metrics. */
    public static final String TIME_RANGE_ATTRIBUTE = SearchRequestAttributesExtractor.TIME_RANGE_FILTER_FROM_ATTRIBUTE;
    /** The name of the root Kibana context, as in the query log. */
    public static final String KIBANA_CONTEXT_ATTRIBUTE = "es_query_kibana_context";
    /** The type of the leaf Kibana context, as in the query log. */
    public static final String KIBANA_LEAF_ATTRIBUTE = "es_query_kibana_leaf";

    /** How a query ended. */
    public enum Outcome {
        SUCCESS,
        FAILED,
        CANCELLED
    }

    /** The query languages, as {@link QueryCaptureContext#getType()}; PromQL queries run through the ES|QL sink. */
    private static final List<String> LANGUAGES = List.of("dsl", "esql", "promql");

    public static final MetricAttributeSchema ATTRIBUTES = MetricAttributeSchema.of(
        "es.query",
        Attribute.of(LANGUAGE_ATTRIBUTE, LANGUAGES),
        Attribute.of(OUTCOME_ATTRIBUTE, Outcome.class),
        Attribute.of(TIME_RANGE_ATTRIBUTE, Arrays.stream(TimeRangeBucket.values()).map(TimeRangeBucket::label).toList())
    );

    /** The attributes of the cost counters. */
    public static final MetricAttributeSchema COST_ATTRIBUTES = MetricAttributeSchema.of(
        "es.query.cost",
        Attribute.of(LANGUAGE_ATTRIBUTE, LANGUAGES),
        Attribute.of(KIBANA_CONTEXT_ATTRIBUTE, KibanaNames.contextNames()),
        Attribute.of(KIBANA_LEAF_ATTRIBUTE, KibanaNames.leafNames())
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
    private final LongCounter loadTime;
    private final LongCounter cpuTime;
    private final LongCounter waitTime;

    public QueryMetrics(MeterRegistry meterRegistry) {
        this.total = meterRegistry.registerLongCounter(QUERY_TOTAL, "The number of queries, of any language", "count");
        this.duration = meterRegistry.registerLongHistogram(
            QUERY_DURATION,
            "The took time of queries, of any language, that returned results",
            "millis",
            DURATION_BUCKETS
        );
        this.loadTime = meterRegistry.registerLongCounter(QUERY_LOAD_TIME, "The search load of queries, of any language", "nanos");
        this.cpuTime = meterRegistry.registerLongCounter(QUERY_CPU_TIME, "The search CPU time of queries, of any language", "nanos");
        this.waitTime = meterRegistry.registerLongCounter(
            QUERY_WAIT_TIME,
            "The time queries, of any language, waited for a search thread",
            "nanos"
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

    /**
     * Records the cost of a query that completed, whatever its outcome: a query that failed or was cancelled used the resources it
     * ran with.
     */
    public void recordCost(QueryCaptureContext context, SearchLoadMetrics load) {
        Map<String, Object> recorded = new HashMap<>();
        recorded.put(LANGUAGE_ATTRIBUTE, context.getType());
        context.getKibanaContext().ifPresent(kibana -> {
            recorded.put(KIBANA_CONTEXT_ATTRIBUTE, KibanaNames.context(kibana.root()));
            if (kibana.leaf() != null) {
                recorded.put(KIBANA_LEAF_ATTRIBUTE, KibanaNames.leaf(kibana.leaf()));
            }
        });
        Map<String, Object> attributes = COST_ATTRIBUTES.check(recorded);
        loadTime.incrementBy(load.loadNanos(), attributes);
        cpuTime.incrementBy(load.cpuNanos(), attributes);
        waitTime.incrementBy(load.waitingNanos(), attributes);
    }
}
