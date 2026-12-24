/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.common.logging.activity.QueryMetrics;
import org.elasticsearch.common.logging.activity.QuerySink;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.execution.PlanExecutor;
import org.elasticsearch.xpack.esql.telemetry.PlanTelemetryManager;

import java.util.Map;
import java.util.function.Predicate;

/**
 * Records the metrics of ES|QL queries when they complete, see {@link PlanTelemetryManager#recordQuery}. Queries of system indices
 * only are left out: they say little about users.
 */
public final class EsqlQueryMetricsSink extends QuerySink<EsqlCaptureContext> {
    private final PlanTelemetryManager planTelemetryManager;
    private final QueryMetrics queryMetrics;
    private final Predicate<String> systemChecker;

    public EsqlQueryMetricsSink(PlanTelemetryManager planTelemetryManager, QueryMetrics queryMetrics, Predicate<String> systemChecker) {
        super(() -> "esql_query_metrics");
        this.planTelemetryManager = planTelemetryManager;
        this.queryMetrics = queryMetrics;
        this.systemChecker = systemChecker;
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public void accept(EsqlCaptureContext context) {
        if (context.isSystemSearch(systemChecker)) {
            return;
        }
        Map<String, Object> attributes = PlanTelemetryManager.queryAttributes(
            context.sourceCommand(),
            context.getRequestedTimeRange().orElse(null)
        );
        QueryMetricsListener.Outcome outcome = PlanExecutor.outcomeOf(context.getError());
        TimeValue took = TimeValue.timeValueNanos(context.getTookInNanos());
        planTelemetryManager.recordQuery(attributes, outcome, took);
        queryMetrics.record(context, attributes, queryOutcome(outcome), took);
        context.getRollupCounters().ifPresent(rollup -> queryMetrics.recordCost(context, rollup.searchLoad()));
    }

    private static QueryMetrics.Outcome queryOutcome(QueryMetricsListener.Outcome outcome) {
        return switch (outcome) {
            case SUCCESS -> QueryMetrics.Outcome.SUCCESS;
            case FAILED -> QueryMetrics.Outcome.FAILED;
            case CANCELLED -> QueryMetrics.Outcome.CANCELLED;
        };
    }
}
