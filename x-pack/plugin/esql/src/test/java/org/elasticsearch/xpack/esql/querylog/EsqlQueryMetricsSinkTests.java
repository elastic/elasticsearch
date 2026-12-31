/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.common.logging.activity.QueryMetrics;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.telemetry.PlanTelemetryManager;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.common.logging.activity.QueryMetrics.LANGUAGE_ATTRIBUTE;
import static org.elasticsearch.common.logging.activity.QueryMetrics.OUTCOME_ATTRIBUTE;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class EsqlQueryMetricsSinkTests extends ESTestCase {

    private final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
    private final EsqlQueryMetricsSink sink = new EsqlQueryMetricsSink(
        new PlanTelemetryManager(meterRegistry),
        new QueryMetrics(meterRegistry),
        index -> index.startsWith(".")
    );

    /** The duration of the queries that returned results is the took time of the context. */
    public void testTookTime() {
        long tookMillis = randomLongBetween(1, 10_000);
        sink.accept(new EsqlCaptureContext(task(), request(), TimeValue.timeValueMillis(tookMillis).nanos()) {});
        List<Measurement> durations = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_HISTOGRAM, QueryMetrics.QUERY_DURATION);
        assertThat(durations, hasSize(1));
        assertThat(durations.getFirst().getLong(), equalTo(tookMillis));
    }

    public void testFailedQueryRecordsItsCost() {
        sink.accept(failed(new RuntimeException("query failed")));
        assertThat(outcomes(), equalTo(List.of("failed")));
        List<Measurement> load = meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_LOAD_TIME);
        assertThat(load, hasSize(1));
        assertThat(load.getFirst().getLong(), equalTo(3L));
        assertThat(load.getFirst().attributes().get(LANGUAGE_ATTRIBUTE), equalTo("esql"));
    }

    public void testCancelledQuery() {
        sink.accept(failed(new TaskCancelledException("cancelled")));
        assertThat(outcomes(), equalTo(List.of("cancelled")));
    }

    private List<String> outcomes() {
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, QueryMetrics.QUERY_TOTAL)
            .stream()
            .map(m -> (String) m.attributes().get(OUTCOME_ATTRIBUTE))
            .toList();
    }

    private static EsqlCaptureContext failed(Exception failure) {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        DriverCompletionInfo work = new DriverCompletionInfo(
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            new SearchLoadMetrics(3, 2, 1),
            0,
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of()
        );
        executionInfo.addFailedWork(work);
        return new EsqlCaptureContextBuilder(task(), request(), executionInfo).build(failure);
    }

    private static Task task() {
        return new Task(1, "transport", EsqlQueryAction.NAME, "", TaskId.EMPTY_TASK_ID, Map.of());
    }

    private static EsqlQueryRequest request() {
        return syncEsqlQueryRequest("FROM test | LIMIT 1");
    }
}
