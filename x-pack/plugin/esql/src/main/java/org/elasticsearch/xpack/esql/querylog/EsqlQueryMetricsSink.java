/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.common.logging.activity.QuerySink;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.esql.execution.PlanExecutor;
import org.elasticsearch.xpack.esql.telemetry.PlanTelemetryManager;

import java.util.function.Predicate;

/**
 * Records the metrics of ES|QL queries when they complete, see {@link PlanTelemetryManager#recordQuery}. Queries of system indices
 * only are left out: they say little about users.
 */
public final class EsqlQueryMetricsSink extends QuerySink<EsqlCaptureContext> {
    private final PlanTelemetryManager planTelemetryManager;
    private final Predicate<String> systemChecker;

    public EsqlQueryMetricsSink(PlanTelemetryManager planTelemetryManager, Predicate<String> systemChecker) {
        super(() -> "esql_query_metrics");
        this.planTelemetryManager = planTelemetryManager;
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
        planTelemetryManager.recordQuery(
            PlanTelemetryManager.queryAttributes(context.sourceCommand(), context.getRequestedTimeRange().orElse(null)),
            PlanExecutor.outcomeOf(context.getError()),
            TimeValue.timeValueNanos(context.getTookInNanos())
        );
    }
}
