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
import org.elasticsearch.telemetry.metric.LongAsyncGauge;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Metrics for the live values coordinating-query admission reads on this node. The count is the coordinating queries
 * whose coordination part is still open. The memory gauge is the bytes charged through the query circuit breakers,
 * which leaves out bytes charged straight to the node request breaker. The histogram is the most bytes one query held
 * at once, recorded once when that query is forgotten.
 */
public final class QueryAdmissionMetrics implements Releasable {

    /** Upper bounds in bytes, from 0 and then powers of two through 4TB. */
    private static final List<Long> QUERY_MEMORY_PEAK_BUCKETS = Stream.concat(
        Stream.of(0L),
        IntStream.rangeClosed(10, 42).mapToObj(exponent -> 1L << exponent)
    ).toList();

    public static final String COORDINATING_QUERIES_CURRENT = "es.search.admission.coordinating_queries.current";
    public static final String QUERY_MEMORY_CURRENT = "es.search.admission.query_memory.current";
    public static final String QUERY_MEMORY_PEAK = "es.search.admission.query_memory.peak";

    private final LongAsyncGauge coordinatingQueriesCurrent;
    private final LongAsyncGauge queryMemoryCurrent;

    private QueryAdmissionMetrics(LongAsyncGauge coordinatingQueriesCurrent, LongAsyncGauge queryMemoryCurrent) {
        this.coordinatingQueriesCurrent = coordinatingQueriesCurrent;
        this.queryMemoryCurrent = queryMemoryCurrent;
    }

    /**
     * Registers the metrics. The gauges read {@code scheduler} when reported. The histogram records each query when it
     * is forgotten. The gauges stop when this is closed.
     */
    public static QueryAdmissionMetrics create(MeterRegistry meterRegistry, QueryScheduler scheduler) {
        LongHistogram queryMemoryPeak = meterRegistry.registerLongHistogram(
            QUERY_MEMORY_PEAK,
            "The most bytes one query held at once through its query circuit breaker, recorded when the query is forgotten",
            "By",
            QUERY_MEMORY_PEAK_BUCKETS
        );
        scheduler.onQueryForgotten(queryMemoryPeak::record);
        return new QueryAdmissionMetrics(
            meterRegistry.registerLongAsyncGauge(
                COORDINATING_QUERIES_CURRENT,
                "Coordinating queries whose coordination part is still open on this node",
                "count",
                () -> scheduler.coordinatingQueries()
            ),
            meterRegistry.registerLongAsyncGauge(
                QUERY_MEMORY_CURRENT,
                "Bytes charged through the query circuit breakers on this node",
                "By",
                () -> scheduler.memoryBytes()
            )
        );
    }

    @Override
    public void close() {
        Releasables.close(coordinatingQueriesCurrent::close, queryMemoryCurrent::close);
    }
}
