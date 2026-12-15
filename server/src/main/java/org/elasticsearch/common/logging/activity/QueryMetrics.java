/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.logging.activity;

import org.elasticsearch.action.search.TimeRangeBucket;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * Records every query, whatever its language, in one family of metrics, so that the cost and performance of queries can be
 * compared by where they come from. Attributes are bounded, see {@link KibanaNames}.
 */
public class QueryMetrics extends QuerySink<QueryCaptureContext> {

    public static final Setting<Boolean> QUERY_METRICS_ENABLED = Setting.boolSetting(
        "elasticsearch.query_metrics.enabled",
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    public static final String QUERY_TOTAL = "es.query.total";
    public static final String QUERY_DURATION = "es.query.duration.histogram";
    public static final String QUERY_LOAD_TIME = "es.query.load.time.total";
    public static final String QUERY_CPU_TIME = "es.query.cpu.time.total";
    public static final String QUERY_WAIT_TIME = "es.query.wait.time.total";

    public static final String LANGUAGE_ATTRIBUTE = "es_query_language";
    public static final String OUTCOME_ATTRIBUTE = "es_query_outcome";
    public static final String TARGET_ATTRIBUTE = "es_query_target";
    public static final String TIME_RANGE_ATTRIBUTE = "es_query_time_range";
    public static final String CONTEXT_ATTRIBUTE = "es_query_kibana_context";
    public static final String LEAF_ATTRIBUTE = "es_query_kibana_leaf";

    static final String SUCCESS = "success";
    static final String FAILURE = "failure";
    static final String TIMED_OUT = "timed_out";
    static final String USER = "user";
    static final String SYSTEM = "system";

    private final LongCounter total;
    private final LongHistogram duration;
    private final LongCounter loadTime;
    private final LongCounter cpuTime;
    private final LongCounter waitTime;
    private final Predicate<String> systemChecker;
    private volatile boolean enabled;

    @SuppressWarnings("this-escape")
    public QueryMetrics(ClusterSettings settings, MeterRegistry meterRegistry, Predicate<String> systemChecker) {
        super(() -> "query_metrics");
        this.total = meterRegistry.registerLongCounter(QUERY_TOTAL, "The number of queries, of any language", "count");
        this.duration = meterRegistry.registerLongHistogram(QUERY_DURATION, "The took time of queries, of any language", "millis");
        this.loadTime = meterRegistry.registerLongCounter(QUERY_LOAD_TIME, "The search load of queries, of any language", "nanos");
        this.cpuTime = meterRegistry.registerLongCounter(QUERY_CPU_TIME, "The search CPU time of queries, of any language", "nanos");
        this.waitTime = meterRegistry.registerLongCounter(
            QUERY_WAIT_TIME,
            "The time queries, of any language, waited for a search thread",
            "nanos"
        );
        this.systemChecker = systemChecker;
        settings.initializeAndWatch(QUERY_METRICS_ENABLED, v -> enabled = v);
    }

    @Override
    public boolean isEnabled() {
        return enabled;
    }

    @Override
    public void accept(QueryCaptureContext context) {
        Map<String, Object> attributes = attributes(context, systemChecker);
        total.incrementBy(1, attributes);
        duration.record(TimeUnit.NANOSECONDS.toMillis(context.getTookInNanos()), attributes);
        SearchLoadMetrics load = context.getSearchLoad();
        if (load != null) {
            loadTime.incrementBy(load.loadNanos(), attributes);
            cpuTime.incrementBy(load.cpuNanos(), attributes);
            waitTime.incrementBy(load.waitingNanos(), attributes);
        }
    }

    static Map<String, Object> attributes(QueryCaptureContext context, Predicate<String> systemChecker) {
        Map<String, Object> attributes = new HashMap<>(8);
        attributes.put(LANGUAGE_ATTRIBUTE, context.getType());
        attributes.put(OUTCOME_ATTRIBUTE, context.isSuccess() == false ? FAILURE : context.isTimedOut() ? TIMED_OUT : SUCCESS);
        attributes.put(TARGET_ATTRIBUTE, context.isSystemSearch(systemChecker) ? SYSTEM : USER);
        Long from = context.getTimeRangeFromMillis();
        if (from != null) {
            attributes.put(TIME_RANGE_ATTRIBUTE, TimeRangeBucket.resolve(context.getStartTimeMillis() - from));
        }
        context.getKibanaContext().ifPresent(kibana -> {
            attributes.put(CONTEXT_ATTRIBUTE, KibanaNames.context(kibana.root()));
            if (kibana.leaf() != null) {
                attributes.put(LEAF_ATTRIBUTE, KibanaNames.leaf(kibana.leaf()));
            }
        });
        return attributes;
    }

}
