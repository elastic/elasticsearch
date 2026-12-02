/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class EsqlCaptureContextBuilderTests extends ESTestCase {

    /** The log of a query that failed has what it did before it failed. */
    public void testBuildWithExceptionProducesFailureContext() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        executionInfo.initCluster("", "local", "orders");
        executionInfo.addDataset("sales", "s3_main");
        executionInfo.addFailedWork(
            new DriverCompletionInfo(
                1,
                2,
                3,
                4,
                5,
                6,
                70,
                8,
                SearchLoadMetrics.EMPTY,
                List.of(),
                List.of(),
                Map.of(),
                false,
                false,
                Set.of()
            )
        );
        EsqlCaptureContextBuilder builder = new EsqlCaptureContextBuilder(
            new Task(1, "transport", EsqlQueryAction.NAME, "", TaskId.EMPTY_TASK_ID, Map.of()),
            syncEsqlQueryRequest("FROM orders, sales | LIMIT 1"),
            executionInfo
        );

        EsqlCaptureContext context = builder.build(new RuntimeException("query failed"));

        assertFalse(context.isSuccess());
        assertThat(context.getIndices(), arrayContaining("orders"));
        assertThat(context.getQueryProfile().orElseThrow(), sameInstance(executionInfo.queryProfile()));
        assertThat(context.getDatasets(), arrayContaining("sales"));
        assertThat(context.getDataSources(), arrayContaining("s3_main"));
        assertThat(context.getRollupCounters().orElseThrow().cpuNanos(), equalTo(70L));
    }

    /** A request refused before its query had an execution info is logged with just the error. */
    public void testBuildWithExceptionWithoutExecutionInfo() {
        EsqlCaptureContextBuilder builder = new EsqlCaptureContextBuilder(
            new Task(1, "transport", EsqlQueryAction.NAME, "", TaskId.EMPTY_TASK_ID, Map.of()),
            syncEsqlQueryRequest("FROM orders | LIMIT 1"),
            null
        );

        EsqlCaptureContext context = builder.build(new RuntimeException("refused"));

        assertFalse(context.isSuccess());
        assertNull(context.getIndices());
        assertNull(context.getDatasets());
        assertNull(context.getViews());
        assertTrue(context.getQueryProfile().isEmpty());
        assertTrue(context.getRollupCounters().isEmpty());
    }
}
