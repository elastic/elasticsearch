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
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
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
import java.util.Set;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.emptyArray;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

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
        EsqlExecutionInfo executionInfo = makeExecutionInfoWithTook();
        executionInfo.addDataset("ds", "src");
        executionInfo.addFailedWork(work(70));

        EsqlStreamCaptureContextBuilder builder = new EsqlStreamCaptureContextBuilder(
            task(),
            request,
            executionInfo,
            publisher,
            () -> null
        );
        RuntimeException ex = new RuntimeException("query failed");

        EsqlCaptureContext context = builder.build(ex);

        assertFalse(context instanceof EsqlStreamCaptureContext);
        assertFalse("failure context must report isSuccess() == false", context.isSuccess());
        assertThat(context.getTookInNanos(), greaterThanOrEqualTo(0L));
        // what the query did before it failed
        assertThat(context.getQueryProfile().orElseThrow(), sameInstance(executionInfo.queryProfile()));
        assertThat(context.getDatasets(), arrayContaining("ds"));
        assertThat(context.getDataSources(), arrayContaining("src"));
        // the views come from the request, so a failure still logs them
        assertThat(context.getViews(), arrayContaining("v"));
        assertThat(
            context.getRollupCounters().orElseThrow(),
            equalTo(new EsqlCaptureContext.RollupCounters(1, 2, 3, 4, 5, 6, 70, 8, SearchLoadMetrics.EMPTY, 0))
        );
    }

    /** A failure after the compute completed, while the stream was written: the log has what the compute did, as metering does. */
    public void testBuildWithExceptionAfterCompletionLogsTheCompletedWork() {
        EsqlExecutionInfo executionInfo = makeExecutionInfoWithTook();
        Result result = new Result(List.of(), List.of(), Map.of(), EsqlTestUtils.TEST_CFG, work(90), executionInfo, null);
        EsqlStreamCaptureContextBuilder builder = new EsqlStreamCaptureContextBuilder(
            task(),
            syncEsqlQueryRequest("FROM test | LIMIT 1"),
            executionInfo,
            new PageStreamPublisher(),
            () -> result
        );

        EsqlCaptureContext context = builder.build(new RuntimeException("footer failed"));

        assertFalse(context.isSuccess());
        assertThat(
            context.getRollupCounters().orElseThrow(),
            equalTo(new EsqlCaptureContext.RollupCounters(1, 2, 3, 4, 5, 6, 90, 8, SearchLoadMetrics.EMPTY, 0))
        );
    }

    static DriverCompletionInfo work(long cpuNanos) {
        return new DriverCompletionInfo(
            1,
            2,
            3,
            4,
            0,
            5,
            6,
            cpuNanos,
            8,
            SearchLoadMetrics.EMPTY,
            0,
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of()
        );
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

    /** A dataset written in the query has no name, and reading one next to system indices still makes the query no system search. */
    public void testSystemSearchCountsADatasetWithNoName() {
        Predicate<String> system = name -> name.startsWith(".");
        EsqlExecutionInfo withInline = makeExecutionInfoWithTook();
        withInline.initCluster("", "local", ".sys");
        withInline.addInlineDataSource("s3_main");
        EsqlCaptureContext context = successContext(withInline);
        assertThat(context.getDataSources(), arrayContaining("s3_main"));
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
