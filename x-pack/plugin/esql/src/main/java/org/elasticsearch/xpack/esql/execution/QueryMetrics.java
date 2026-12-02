/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.execution;

import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.action.EsqlQueryProfile;

import java.util.Map;

/**
 * The per-query metrics that metering receives. Metering and the query log both build them here, so the log always carries
 * the values a query was metered with.
 */
public final class QueryMetrics {

    private QueryMetrics() {}

    /**
     * The metrics of a query, keyed by the {@link QueryMetricsListener} names.
     *
     * @param profile the query's profile, for planning and split discovery
     * @param cpuNanos, readCpuNanos, driverNanos, readNanos, bytesRead what the query's drivers reported
     */
    public static Map<String, Long> of(
        EsqlQueryProfile profile,
        long cpuNanos,
        long readCpuNanos,
        long driverNanos,
        long readNanos,
        long bytesRead
    ) {
        return Map.of(
            QueryMetricsListener.PLANNING_NANOS,
            planningNanos(profile),
            QueryMetricsListener.PLANNING_CPU_NANOS,
            profile.planningCpuNanos(),
            QueryMetricsListener.CPU_NANOS,
            cpuNanos,
            QueryMetricsListener.DRIVER_NANOS,
            driverNanos,
            QueryMetricsListener.READ_NANOS,
            readNanos,
            QueryMetricsListener.READ_CPU_NANOS,
            readCpuNanos,
            QueryMetricsListener.SPLIT_DISCOVERY_NANOS,
            profile.splitDiscoveryNanos(),
            QueryMetricsListener.SPLIT_DISCOVERY_CPU_NANOS,
            profile.splitDiscoveryCpuNanos(),
            QueryMetricsListener.BYTES_READ,
            bytesRead
        );
    }

    /**
     * Wall time of planning. A query that failed while it was planned never stopped the planning span, so it is measured up to now.
     */
    static long planningNanos(EsqlQueryProfile profile) {
        var planning = profile.planning();
        return planning.timeSpan() != null ? planning.timeSpan().durationInNanos() : planning.timeSinceStarted().nanos();
    }
}
