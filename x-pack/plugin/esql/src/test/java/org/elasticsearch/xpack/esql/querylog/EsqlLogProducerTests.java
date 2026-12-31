/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.index.ActionLoggingFields;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.streaming.PageStreamPublisher;

import java.util.Map;

import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;

public class EsqlLogProducerTests extends ESTestCase {
    private static final String PEAK_MEMORY_FIELD = QueryLogging.QUERY_FIELD_RESOURCES_PEAK_MEMORY;

    /**
     * A failed query logs the peak memory it held before it failed, which covers its coordinator.
     */
    public void testFailedQueryLogsItsPeakMemory() {
        long peakMemoryBytes = randomLongBetween(1, Long.MAX_VALUE);
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        executionInfo.addFailedWork(DriverCompletionInfo.EMPTY.withPeakMemory(peakMemoryBytes));

        ESLogMessage message = produce(failureContext(executionInfo));

        assertThat(message.get(PEAK_MEMORY_FIELD), equalTo(Long.toString(peakMemoryBytes)));
    }

    /**
     * A query refused before it had an execution info measured nothing, so it logs no peak memory.
     */
    public void testRefusedQueryLogsNoPeak() {
        Task task = new Task(1, "transport", EsqlQueryAction.NAME, "", TaskId.EMPTY_TASK_ID, Map.of());
        EsqlQueryRequest request = syncEsqlQueryRequest("FROM test | LIMIT 1");
        ESLogMessage message = produce(new EsqlCaptureContextBuilder(task, request, null).build(new RuntimeException("refused")));

        assertNull(message.get(PEAK_MEMORY_FIELD));
    }

    /**
     * A query that failed before anything was measured logs its work, all of it 0, peak memory included.
     */
    public void testFailedQueryWithoutMeasuredMemoryLogsAPeakOfZero() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ESLogMessage message = produce(failureContext(executionInfo));

        assertThat(message.get(PEAK_MEMORY_FIELD), equalTo("0"));
        assertThat(message.get(QueryLogging.QUERY_FIELD_RESOURCES_LOAD), equalTo("0"));
    }

    /** The context of a failed query, built for a sync or a streamed query. */
    private EsqlCaptureContext failureContext(EsqlExecutionInfo executionInfo) {
        Task task = new Task(1, "transport", EsqlQueryAction.NAME, "", TaskId.EMPTY_TASK_ID, Map.of());
        EsqlQueryRequest request = syncEsqlQueryRequest("FROM test | LIMIT 1");
        RuntimeException failure = new RuntimeException("query failed");
        if (randomBoolean()) {
            return new EsqlCaptureContextBuilder(task, request, executionInfo).build(failure);
        }
        return new EsqlStreamCaptureContextBuilder(task, request, executionInfo, new PageStreamPublisher(), () -> null).build(failure);
    }

    private static ESLogMessage produce(EsqlCaptureContext context) {
        return new EsqlLogProducer().produce(context, new ActionLoggingFields(null) {}, ToXContent.EMPTY_PARAMS).orElseThrow();
    }
}
