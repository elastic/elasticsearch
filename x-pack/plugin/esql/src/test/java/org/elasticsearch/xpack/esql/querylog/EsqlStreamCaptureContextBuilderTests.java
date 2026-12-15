/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.session.Result;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.emptyArray;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;

public class EsqlStreamCaptureContextBuilderTests extends ESTestCase {

    public void testBuildWithNullOverallTookUsesElapsed() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        // overallTook() returns null because markEndQuery was never called.
        assertNull("precondition: overallTook must be null", executionInfo.overallTook());

        PageStreamPublisher publisher = new PageStreamPublisher();
        Result result = makeResult(executionInfo);

        EsqlStreamCaptureContextBuilder builder = new EsqlStreamCaptureContextBuilder(
            task(),
            syncEsqlQueryRequest("FROM test | LIMIT 1"),
            executionInfo,
            publisher,
            () -> result
        );

        EsqlCaptureContext context = builder.build(ActionResponse.Empty.INSTANCE);

        assertThat("context must be streaming-specific on success path", context, instanceOf(EsqlStreamCaptureContext.class));
        assertThat(context.getTookInNanos(), greaterThanOrEqualTo(0L));
        assertThat(context.getResultCount(), equalTo(0)); // publisher has no rows
        // the query resolved no dataset
        assertThat(context.getDatasets(), emptyArray());
        assertThat(context.getDataSources(), emptyArray());
    }

    public void testBuildWithNullResultDegradesGracefully() {
        EsqlExecutionInfo executionInfo = makeExecutionInfoWithTook();

        PageStreamPublisher publisher = new PageStreamPublisher();

        EsqlStreamCaptureContextBuilder builder = new EsqlStreamCaptureContextBuilder(
            task(),
            syncEsqlQueryRequest("FROM test | LIMIT 1"),
            executionInfo,
            publisher,
            () -> null
        );

        EsqlCaptureContext context = builder.build(ActionResponse.Empty.INSTANCE);

        assertFalse(
            "a null Result must produce a plain EsqlCaptureContext, not a streaming subclass",
            context instanceof EsqlStreamCaptureContext
        );
        assertThat(context.getResultCount(), equalTo(0));
        assertNull(context.getIndices());
        assertNull(context.getDatasets());
        assertNull(context.getDataSources());
    }

    public void testBuildWithExceptionProducesFailureContext() {
        EsqlQueryRequest request = syncEsqlQueryRequest("FROM test | LIMIT 1");
        request.setViewSettings(Map.of("v", ViewQuerySettings.DEFAULTS));
        PageStreamPublisher publisher = new PageStreamPublisher();

        EsqlStreamCaptureContextBuilder builder = new EsqlStreamCaptureContextBuilder(
            task(),
            request,
            makeExecutionInfoWithTook(),
            publisher,
            () -> null
        );
        RuntimeException ex = new RuntimeException("query failed");

        EsqlCaptureContext context = builder.build(ex);

        assertFalse(context instanceof EsqlStreamCaptureContext);
        assertFalse("failure context must report isSuccess() == false", context.isSuccess());
        assertThat(context.getTookInNanos(), greaterThanOrEqualTo(0L));
        assertNull(context.getDatasets());
        assertNull(context.getDataSources());
        // the views come from the request, so a failure still logs them
        assertThat(context.getViews(), arrayContaining("v"));
    }

    public void testBuildSuccessProducesStreamingContext() {
        EsqlExecutionInfo executionInfo = makeExecutionInfoWithTook();
        PageStreamPublisher publisher = new PageStreamPublisher();
        Result result = makeResult(executionInfo);

        EsqlStreamCaptureContextBuilder builder = new EsqlStreamCaptureContextBuilder(
            task(),
            syncEsqlQueryRequest("FROM test | LIMIT 1"),
            executionInfo,
            publisher,
            () -> result
        );
        EsqlCaptureContext context = builder.build(ActionResponse.Empty.INSTANCE);

        assertThat("successful build with a Result must yield a streaming context", context, instanceOf(EsqlStreamCaptureContext.class));
        assertThat(context.getTookInNanos(), greaterThan(0L));
        assertThat(context.getResultCount(), equalTo(0)); // no rows published
    }

    /** A query that read only system indices is a system search, and one that read a dataset next to them is not. */
    public void testSystemSearchCountsDatasets() {
        Predicate<String> system = name -> name.startsWith(".");
        EsqlExecutionInfo systemOnly = makeExecutionInfoWithTook();
        systemOnly.initCluster("", "local", ".sys");
        assertTrue(successContext(systemOnly).isSystemSearch(system));

        EsqlExecutionInfo withDataset = makeExecutionInfoWithTook();
        withDataset.initCluster("", "local", ".sys");
        withDataset.addDataset("sales", "s3_main");
        EsqlCaptureContext context = successContext(withDataset);
        assertThat(context.getIndices(), arrayContaining(".sys"));
        assertFalse(context.isSystemSearch(system));
    }

    private static EsqlCaptureContext successContext(EsqlExecutionInfo executionInfo) {
        Result result = makeResult(executionInfo);
        return new EsqlStreamCaptureContextBuilder(
            task(),
            syncEsqlQueryRequest("FROM .sys | LIMIT 1"),
            executionInfo,
            new PageStreamPublisher(),
            () -> result
        ).build(ActionResponse.Empty.INSTANCE);
    }

    private static Task task() {
        return new Task(1, "transport", EsqlQueryAction.NAME, "", TaskId.EMPTY_TASK_ID, Map.of());
    }

    private static EsqlExecutionInfo makeExecutionInfoWithTook() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        info.markEndQuery();
        return info;
    }

    private static Result makeResult(EsqlExecutionInfo executionInfo) {
        return new Result(List.of(), List.of(), Map.of(), EsqlTestUtils.TEST_CFG, DriverCompletionInfo.EMPTY, executionInfo, null);
    }
}
