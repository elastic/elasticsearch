/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;

import java.io.IOException;

/**
 * The cost of a query over external sources: the four CPU components that are counted and their sum. It is the one place that
 * reads these four values from a query, for the quantity given to the {@link QueryMetricsListener} and for the {@code cost} object
 * of the response profile, so the two cannot report different numbers. The sum is {@link QueryMetricsListener#billedCpuNanos}.
 * <p>
 * Driver {@code cpu_nanos} alone is not the cost: reading, decompression and decoding of external files run on I/O threads and are
 * counted in {@code read_cpu_nanos}.
 */
public record QueryCost(long planningCpuNanos, long splitDiscoveryCpuNanos, long executionCpuNanos, long readCpuNanos) {

    /**
     * Name of the unit of {@link #fqs()}, federated query seconds, in the response. A rename is this constant.
     */
    public static final String UNIT_NAME = "fqs";

    static final String PLANNING_CPU = EsqlQueryProfile.PLANNING_CPU;
    static final String SPLIT_DISCOVERY_CPU = EsqlQueryProfile.SPLIT_DISCOVERY_CPU;
    static final String EXECUTION_CPU = "cpu_nanos";
    static final String READ_CPU = "read_cpu_nanos";

    public static final ProfileSchema<QueryCost> PROFILE_SCHEMA = ProfileSchema.of(QueryCost.class, QueryCost::toXContent)
        .required(UNIT_NAME, ProfileSchema.number())
        .required(EXECUTION_CPU, ProfileSchema.integer())
        .required(READ_CPU, ProfileSchema.integer())
        .required(PLANNING_CPU, ProfileSchema.integer())
        .required(SPLIT_DISCOVERY_CPU, ProfileSchema.integer())
        .build();

    /**
     * The cost of a query: the coordinator's planning and split discovery from its profile, and the work of the drivers, which is
     * the completion info of the query ({@code executionCpuNanos}, {@code readCpuNanos}).
     */
    public static QueryCost of(EsqlQueryProfile queryProfile, long executionCpuNanos, long readCpuNanos) {
        return new QueryCost(queryProfile.planningCpuNanos(), queryProfile.splitDiscoveryCpuNanos(), executionCpuNanos, readCpuNanos);
    }

    /** As {@link #of(EsqlQueryProfile, long, long)}, with the driver CPU taken from the completion info so that it cannot be swapped. */
    public static QueryCost of(EsqlQueryProfile queryProfile, DriverCompletionInfo completionInfo) {
        return of(queryProfile, completionInfo.cpuNanos(), completionInfo.readCpuNanos());
    }

    /**
     * The cost of a query for its response profile: {@code null} if the query read no external source, which has no cost.
     * {@code executionInfo} is null when there is none.
     */
    @Nullable
    public static QueryCost ifExternalSource(@Nullable EsqlExecutionInfo executionInfo, DriverCompletionInfo completionInfo) {
        return executionInfo != null && executionInfo.externalSource() ? of(executionInfo.queryProfile(), completionInfo) : null;
    }

    /**
     * As {@link #ifExternalSource(EsqlExecutionInfo, DriverCompletionInfo)}, for a response that holds the driver CPU of the query as
     * the {@code executionCpuNanos} and {@code readCpuNanos} it reports at its root.
     */
    @Nullable
    public static QueryCost ifExternalSource(@Nullable EsqlExecutionInfo executionInfo, long executionCpuNanos, long readCpuNanos) {
        return executionInfo != null && executionInfo.externalSource()
            ? of(executionInfo.queryProfile(), executionCpuNanos, readCpuNanos)
            : null;
    }

    /** The counted quantity, in nanoseconds. */
    public long totalNanos() {
        return QueryMetricsListener.billedCpuNanos(planningCpuNanos, splitDiscoveryCpuNanos, executionCpuNanos, readCpuNanos);
    }

    /** The counted quantity in seconds, not rounded. */
    public double fqs() {
        return totalNanos() / 1e9;
    }

    private static XContentBuilder toXContent(XContentBuilder builder, QueryCost cost, ToXContent.Params params) throws IOException {
        builder.startObject();
        builder.field(UNIT_NAME, cost.fqs());
        builder.field(EXECUTION_CPU, cost.executionCpuNanos);
        builder.field(READ_CPU, cost.readCpuNanos);
        builder.field(PLANNING_CPU, cost.planningCpuNanos);
        builder.field(SPLIT_DISCOVERY_CPU, cost.splitDiscoveryCpuNanos);
        return builder.endObject();
    }
}
