/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v 1".
 */

package org.elasticsearch.search.scheduling;

import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.telemetry.metric.LongAsyncGauge;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Metrics for the live values coordinating-query admission reads on this node. The count is the coordinating queries
 * whose coordination part is still open. The memory gauge is the total bytes all queries on this node hold through
 * their query circuit breakers, which leaves out bytes charged straight to the node request breaker. The histogram is
 * the most bytes one query held at once, recorded once when that query is forgotten.
 * <p>
 * Each series carries {@link #LANGUAGE_ATTRIBUTE}. The values are the ones the shared query metrics use: {@link #DSL}
 * for {@code _search} and {@link #ESQL} for ES|QL. A series is the part of the node total for that language, so the
 * series add up to the value admission reads.
 */
public final class QueryAdmissionMetrics implements Releasable {

    /** Upper bounds in bytes, from 0 and then powers of two through 4TB. */
    private static final List<Long> QUERY_PEAK_MEMORY_BUCKETS = Stream.concat(
        Stream.of(0L),
        IntStream.rangeClosed(10, 42).mapToObj(exponent -> 1L << exponent)
    ).toList();

    public static final String COORDINATING_QUERIES_CURRENT = "es.query.admission.coordinating_queries.current";
    public static final String MEMORY_USAGE = "es.query.admission.memory.usage";
    public static final String MEMORY_PEAK_HISTOGRAM = "es.query.admission.memory.peak.histogram";

    /** Query language, {@link #DSL} or {@link #ESQL}. The same attribute the shared {@code es.query.*} metrics use. */
    public static final String LANGUAGE_ATTRIBUTE = "es_query_language";
    /** {@code _search}. */
    public static final String DSL = "dsl";
    /** ES|QL. */
    public static final String ESQL = "esql";

    /**
     * The language of {@code task}, from its action. An action under {@code /esql} is {@link #ESQL}; every other
     * admitted action, including {@code _search}, is {@link #DSL}.
     */
    public static String languageOf(Task task) {
        String action = task.getAction();
        if (action != null && action.contains("/esql")) {
            return ESQL;
        }
        return DSL;
    }

    private final LongAsyncGauge coordinatingQueriesCurrent;
    private final LongAsyncGauge memoryUsage;

    private QueryAdmissionMetrics(LongAsyncGauge coordinatingQueriesCurrent, LongAsyncGauge memoryUsage) {
        this.coordinatingQueriesCurrent = coordinatingQueriesCurrent;
        this.memoryUsage = memoryUsage;
    }

    /**
     * Registers the metrics. The gauges read {@code scheduler} when reported. The histogram records each query when it
     * is forgotten. The gauges stop when this is closed.
     */
    public static QueryAdmissionMetrics create(MeterRegistry meterRegistry, QueryScheduler scheduler) {
        LongHistogram queryPeakMemory = meterRegistry.registerLongHistogram(
            MEMORY_PEAK_HISTOGRAM,
            "The most bytes one query held at once through its query circuit breaker, recorded when the query is forgotten",
            "By",
            QUERY_PEAK_MEMORY_BUCKETS
        );
        scheduler.onQueryForgotten((peak, language) -> queryPeakMemory.record(peak, Map.of(LANGUAGE_ATTRIBUTE, language)));
        return new QueryAdmissionMetrics(
            meterRegistry.registerLongAsyncGauge(
                COORDINATING_QUERIES_CURRENT,
                "Coordinating queries whose coordination part is still open on this node, by query language",
                "count",
                scheduler::recordCoordinatingQueries
            ),
            meterRegistry.registerLongAsyncGauge(
                MEMORY_USAGE,
                "Total bytes all queries on this node hold through their query circuit breakers, by query language",
                "By",
                scheduler::recordQueryMemory
            )
        );
    }

    @Override
    public void close() {
        Releasables.close(coordinatingQueriesCurrent::close, memoryUsage::close);
    }
}
