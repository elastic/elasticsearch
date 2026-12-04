/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.transport.TransportAddress;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.discovery.MasterNotDiscoveredException;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata.PersistentTask;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ml.action.StartDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.StopDatafeedAction;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedState;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedTimingStats;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.config.JobState;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.action.datafeed.TransportStartDatafeedAction.DatafeedTask;
import org.elasticsearch.xpack.ml.action.datafeed.TransportStartDatafeedActionTests;
import org.elasticsearch.xpack.ml.job.persistence.RestartTimeInfo;
import org.elasticsearch.xpack.ml.job.process.autodetect.AutodetectProcessManager;
import org.elasticsearch.xpack.ml.notifications.AnomalyDetectionAuditor;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.net.InetAddress;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.ml.job.task.OpenJobPersistentTasksExecutorTests.addJobTask;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DatafeedRunnerTests extends ESTestCase {

    private static final String DATAFEED_ID = "datafeed_id";
    private static final String JOB_ID = "job_id";

    private ClusterService clusterService;
    private ThreadPool threadPool;
    private DatafeedJob datafeedJob;
    private DatafeedRunner datafeedRunner;
    private DatafeedContextProvider datafeedContextProvider;
    private DatafeedJobBuilder datafeedJobBuilder;
    private long currentTime = 120000;
    private AnomalyDetectionAuditor auditor;
    private final ArgumentCaptor<ClusterStateListener> capturedClusterStateListener = ArgumentCaptor.forClass(ClusterStateListener.class);
    private AtomicBoolean hasOpenAutodetectCommunicator;

    @Before
    @SuppressWarnings("unchecked")
    public void setUpTests() {
        Job.Builder job = createDatafeedJob().setCreateTime(new Date());

        PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(job.getId(), "node_id", JobState.OPENED, tasksBuilder);
        PersistentTasksCustomMetadata tasks = tasksBuilder.build();
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(
                DiscoveryNodeUtils.create(
                    "node_name",
                    "node_id",
                    new TransportAddress(InetAddress.getLoopbackAddress(), 9300),
                    Collections.emptyMap(),
                    Collections.emptySet()
                )
            )
            .build();
        ClusterState.Builder cs = ClusterState.builder(new ClusterName("cluster_name"))
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasks))
            .nodes(nodes);

        clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(cs.build());
        ClusterSettings clusterSettings = new ClusterSettings(
            Settings.builder().put(MachineLearning.JOB_OPEN_RETRY_TIMEOUT.getKey(), "60m").build(),
            Set.of(MachineLearning.JOB_OPEN_RETRY_TIMEOUT)
        );
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);

        DiscoveryNode dNode = mock(DiscoveryNode.class);
        when(dNode.getName()).thenReturn("this_node_has_a_name");
        when(clusterService.localNode()).thenReturn(dNode);
        auditor = mock(AnomalyDetectionAuditor.class);
        threadPool = mock(ThreadPool.class);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        ExecutorService executorService = mock(ExecutorService.class);
        doAnswer(invocation -> {
            ((Runnable) invocation.getArguments()[0]).run();
            return mock(Future.class);
        }).when(executorService).submit(any(Runnable.class));
        when(threadPool.executor(MachineLearning.DATAFEED_THREAD_POOL_NAME)).thenReturn(executorService);
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(executorService);

        datafeedJob = mock(DatafeedJob.class);
        when(datafeedJob.isRunning()).thenReturn(true);
        when(datafeedJob.stop()).thenReturn(true);
        when(datafeedJob.getJobId()).thenReturn(job.getId());
        when(datafeedJob.getMaxEmptySearches()).thenReturn(null);
        when(datafeedJob.numberOfSearchesIn24Hours()).thenReturn(24L);
        datafeedJobBuilder = mock(DatafeedJobBuilder.class);
        doAnswer(invocationOnMock -> {
            ActionListener<DatafeedJob> listener = (ActionListener<DatafeedJob>) invocationOnMock.getArguments()[2];
            listener.onResponse(datafeedJob);
            return null;
        }).when(datafeedJobBuilder).build(any(), any(), any());

        hasOpenAutodetectCommunicator = new AtomicBoolean(true);
        AutodetectProcessManager autodetectProcessManager = mock(AutodetectProcessManager.class);
        doAnswer(invocation -> hasOpenAutodetectCommunicator.get()).when(autodetectProcessManager).hasOpenAutodetectCommunicator(anyLong());

        datafeedContextProvider = mock(DatafeedContextProvider.class);

        DatafeedConfig.Builder datafeedConfig = createDatafeedConfig(DATAFEED_ID, job.getId());
        givenDatafeedHasNeverRunBefore(job.build(), datafeedConfig.build());

        datafeedRunner = new DatafeedRunner(
            threadPool,
            mock(Client.class),
            clusterService,
            datafeedJobBuilder,
            () -> currentTime,
            auditor,
            autodetectProcessManager,
            datafeedContextProvider,
            MeterRegistry.NOOP
        );

        verify(clusterService).addListener(capturedClusterStateListener.capture());
    }

    public void testCountDatafeedsWithUnavailableProjectsReturnsZeroWhenNoneRunning() {
        assertThat(datafeedRunner.countDatafeedsWithUnavailableProjects(), equalTo(0L));
    }

    public void testCountDatafeedsWithUnavailableProjectsCountsRunningDatafeedsWithSkips() throws Exception {
        CrossClusterSearchStats stats = new CrossClusterSearchStats(java.time.Instant::now);
        stats.update(List.of(available("origin")));
        stats.update(List.of(available("origin"), skipped("P1")));
        when(datafeedJob.getCrossClusterSearchStats()).thenReturn(stats);
        when(datafeedJob.runLookBack(anyLong(), nullable(Long.class))).thenReturn(1L);

        Consumer<Exception> handler = mockConsumer();
        StartDatafeedAction.DatafeedParams params = new StartDatafeedAction.DatafeedParams(DATAFEED_ID, 0L);
        DatafeedTask task = TransportStartDatafeedActionTests.createDatafeedTask(1, "type", "action", null, params, datafeedRunner);
        task = spyDatafeedTask(task);
        datafeedRunner.run(task, false, handler);

        assertThat(datafeedRunner.countDatafeedsWithUnavailableProjects(), equalTo(1L));
    }

    public void testNoDatafeedShouldNotCountAsRealtimeDatafeedPastLookback() {
        assertThat(datafeedRunner.hasRealtimeDatafeedPastLookback(JOB_ID), is(false));
    }

    public void testRealtimeDatafeedPastLookbackShouldCountForItsJobOnly() throws Exception {
        when(datafeedJob.runLookBack(anyLong(), nullable(Long.class))).thenReturn(1L);
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, null);

        datafeedRunner.run(task, false, mockConsumer());

        assertThat(datafeedRunner.hasRealtimeDatafeedPastLookback(JOB_ID), is(true));
        assertThat(datafeedRunner.hasRealtimeDatafeedPastLookback("other_job"), is(false));
    }

    public void testDatafeedDuringLookbackShouldNotCountAsRealtimeDatafeedPastLookback() {
        ExecutorService lookbackNeverRuns = mock(ExecutorService.class);
        when(threadPool.executor(MachineLearning.DATAFEED_THREAD_POOL_NAME)).thenReturn(lookbackNeverRuns);
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, null);

        datafeedRunner.run(task, false, mockConsumer());

        assertThat(datafeedRunner.isRunning(task), is(true));
        assertThat(datafeedRunner.hasRealtimeDatafeedPastLookback(JOB_ID), is(false));
    }

    public void testLookbackOnlyDatafeedShouldNotCountAsRealtimeDatafeedPastLookback() throws Exception {
        when(datafeedJob.runLookBack(0L, 60000L)).thenReturn(1L);
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        when(task.isLookbackOnly()).thenReturn(true);

        datafeedRunner.run(task, false, mockConsumer());

        assertThat(datafeedRunner.isRunning(task), is(true));
        assertThat(datafeedRunner.hasRealtimeDatafeedPastLookback(JOB_ID), is(false));
    }

    private static LinkedClusterState available(String alias) {
        return new LinkedClusterState(alias, LinkedClusterState.Status.AVAILABLE, null, 10L);
    }

    private static LinkedClusterState skipped(String alias) {
        return new LinkedClusterState(alias, LinkedClusterState.Status.SKIPPED, "unavailable", 0L);
    }

    public void testLookbackOnly_WarnsWhenNoDataIsRetrieved() throws Exception {
        when(datafeedJob.runLookBack(0L, 60000L)).thenThrow(new DatafeedJob.EmptyDataCountException(0L, false));
        Consumer<Exception> handler = mockConsumer();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        datafeedRunner.run(task, false, handler);

        verify(threadPool, times(1)).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);
        verify(threadPool, never()).schedule(any(), any(), any(Executor.class));
        ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
        verify(auditor).warning(eq(JOB_ID), message.capture());
        assertThat(message.getValue(), startsWith("Datafeed lookback retrieved no data."));
        assertThat(message.getValue(), containsString("full aggregation interval"));
        assertThat(message.getValue(), containsString("wider time range"));
    }

    public void testLookbackOnlyStoppedDuringLookbackShouldNotAuditNoData() throws Exception {
        AtomicBoolean running = new AtomicBoolean(true);
        when(datafeedJob.isRunning()).thenAnswer(invocation -> running.get());
        when(datafeedJob.runLookBack(0L, 60000L)).thenAnswer(invocation -> {
            running.set(false);
            throw new DatafeedJob.EmptyDataCountException(0L, false);
        });
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        datafeedRunner.run(task, false, mockConsumer());

        verify(datafeedJob).runLookBack(0L, 60000L);
        verify(auditor, never()).warning(eq(JOB_ID), anyString());
    }

    public void testLookbackOnlyIsolatedDuringLookbackShouldNotAuditNoData() throws Exception {
        AtomicBoolean isolated = new AtomicBoolean(false);
        when(datafeedJob.isIsolated()).thenAnswer(invocation -> isolated.get());
        when(datafeedJob.runLookBack(0L, 60000L)).thenAnswer(invocation -> {
            isolated.set(true);
            throw new DatafeedJob.EmptyDataCountException(0L, false);
        });
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        datafeedRunner.run(task, false, mockConsumer());

        verify(datafeedJob).runLookBack(0L, 60000L);
        verify(auditor, never()).warning(eq(JOB_ID), anyString());
    }

    public void testStart_GivenNewlyCreatedJobLookback() throws Exception {
        when(datafeedJob.runLookBack(0L, 60000L)).thenReturn(null);
        Consumer<Exception> handler = mockConsumer();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        datafeedRunner.run(task, false, handler);

        verify(threadPool, times(1)).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);
        verify(threadPool, never()).schedule(any(), any(), any(Executor.class));
    }

    public void testStart_extractionProblem() throws Exception {
        when(datafeedJob.runLookBack(0, 60000L)).thenThrow(new DatafeedJob.ExtractionProblemException(0L, new RuntimeException("dummy")));
        Consumer<Exception> handler = mockConsumer();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        datafeedRunner.run(task, false, handler);

        verify(threadPool, times(1)).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);
        verify(threadPool, never()).schedule(any(), any(), any(Executor.class));
        verify(auditor, times(1)).error(eq(JOB_ID), anyString());
    }

    public void testStart_emptyDataCountException() throws Exception {
        currentTime = 6000000;
        int[] counter = new int[] { 0 };
        doAnswer(invocationOnMock -> {
            if (counter[0]++ < 10) {
                Runnable r = (Runnable) invocationOnMock.getArguments()[0];
                currentTime += 600000;
                r.run();
            }
            return mock(Scheduler.ScheduledCancellable.class);
        }).when(threadPool).schedule(any(), any(), any(Executor.class));

        when(datafeedJob.runLookBack(anyLong(), nullable(Long.class))).thenThrow(new DatafeedJob.EmptyDataCountException(0L, false));
        when(datafeedJob.runRealtime()).thenThrow(new DatafeedJob.EmptyDataCountException(0L, false));

        Consumer<Exception> handler = mockConsumer();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, null);
        datafeedRunner.run(task, false, handler);

        verify(datafeedJob).runLookBack(0L, null);
        verify(threadPool, times(11)).schedule(any(), any(), any(Executor.class));
        verify(auditor, times(1)).warning(JOB_ID, Messages.JOB_AUDIT_DATAFEED_NO_DATA);
        verify(auditor, never()).warning(JOB_ID, Messages.JOB_AUDIT_DATAFEED_LOOKBACK_NO_DATA);
    }

    public void testRealTime_GivenConsecutiveExtractionFailures_StopsAfterThreshold() throws Exception {
        when(datafeedJob.effectiveMaxConsecutiveExtractionFailures()).thenReturn(3L);
        when(datafeedJob.runLookBack(anyLong(), nullable(Long.class))).thenReturn(1L);
        when(datafeedJob.runRealtime()).thenThrow(new DatafeedJob.ExtractionProblemException(1L, new RuntimeException("extraction boom")));

        // Run each scheduled real-time cycle synchronously so the failure counter accumulates until the datafeed stops
        doAnswer(invocationOnMock -> {
            Runnable r = (Runnable) invocationOnMock.getArguments()[0];
            currentTime += 600000;
            r.run();
            return mock(Scheduler.ScheduledCancellable.class);
        }).when(threadPool).schedule(any(), any(), any(Executor.class));

        Consumer<Exception> handler = mockConsumer();
        StartDatafeedAction.DatafeedParams params = new StartDatafeedAction.DatafeedParams(DATAFEED_ID, 0L);
        DatafeedTask task = TransportStartDatafeedActionTests.createDatafeedTask(1, "type", "action", null, params, datafeedRunner);
        task = spyDatafeedTask(task);
        datafeedRunner.run(task, false, handler);

        // Stops on exactly the third consecutive extraction failure
        verify(datafeedJob, times(3)).runRealtime();
        assertThat(datafeedRunner.isRunning(task), is(false));
        verify(auditor).info(
            eq(JOB_ID),
            argThat(
                message -> message != null
                    && message.contains("Datafeed auto-stopped after 3 consecutive real-time extraction failures")
                    && message.contains("extraction boom")
            )
        );
        // The auto-stop is a clean completion, not a task failure: the finish handler must receive null so the
        // persistent task is marked as completed rather than failed. The reason is captured in the audit message above.
        verify(handler).accept(null);
    }

    public void testRealTime_GivenExtractionFailuresBelowThreshold_KeepsRunning() throws Exception {
        when(datafeedJob.effectiveMaxConsecutiveExtractionFailures()).thenReturn(5L);
        when(datafeedJob.runLookBack(anyLong(), nullable(Long.class))).thenReturn(1L);

        AtomicInteger cycles = new AtomicInteger();
        doAnswer(invocationOnMock -> {
            if (cycles.getAndIncrement() < 3) {
                Runnable r = (Runnable) invocationOnMock.getArguments()[0];
                currentTime += 600000;
                r.run();
            }
            return mock(Scheduler.ScheduledCancellable.class);
        }).when(threadPool).schedule(any(), any(), any(Executor.class));
        when(datafeedJob.runRealtime()).thenThrow(new DatafeedJob.ExtractionProblemException(1L, new RuntimeException("extraction boom")));

        Consumer<Exception> handler = mockConsumer();
        StartDatafeedAction.DatafeedParams params = new StartDatafeedAction.DatafeedParams(DATAFEED_ID, 0L);
        DatafeedTask task = TransportStartDatafeedActionTests.createDatafeedTask(1, "type", "action", null, params, datafeedRunner);
        task = spyDatafeedTask(task);
        datafeedRunner.run(task, false, handler);

        // Three failures is below the threshold of five, so the datafeed keeps running
        assertThat(datafeedRunner.isRunning(task), is(true));
    }

    public void testRealTime_GivenStoppingAnalysisProblem() throws Exception {
        Exception cause = new RuntimeException("stopping");
        when(datafeedJob.runLookBack(anyLong(), nullable(Long.class))).thenThrow(new DatafeedJob.AnalysisProblemException(0L, true, cause));

        Consumer<Exception> handler = mockConsumer();
        StartDatafeedAction.DatafeedParams params = new StartDatafeedAction.DatafeedParams(DATAFEED_ID, 0L);
        DatafeedTask task = TransportStartDatafeedActionTests.createDatafeedTask(1, "type", "action", null, params, datafeedRunner);
        task = spyDatafeedTask(task);
        datafeedRunner.run(task, false, handler);

        ArgumentCaptor<DatafeedJob.AnalysisProblemException> analysisProblemCaptor = ArgumentCaptor.forClass(
            DatafeedJob.AnalysisProblemException.class
        );
        verify(handler).accept(analysisProblemCaptor.capture());
        assertThat(analysisProblemCaptor.getValue().getCause(), equalTo(cause));
        verify(auditor).error(JOB_ID, "Datafeed is encountering errors submitting data for analysis: stopping");
        assertThat(datafeedRunner.isRunning(task), is(false));
    }

    public void testRealTime_GivenNonStoppingAnalysisProblem() throws Exception {
        Exception cause = new RuntimeException("non-stopping");
        when(datafeedJob.runLookBack(anyLong(), nullable(Long.class))).thenThrow(
            new DatafeedJob.AnalysisProblemException(0L, false, cause)
        );

        Consumer<Exception> handler = mockConsumer();
        StartDatafeedAction.DatafeedParams params = new StartDatafeedAction.DatafeedParams(DATAFEED_ID, 0L);
        DatafeedTask task = TransportStartDatafeedActionTests.createDatafeedTask(1, "type", "action", null, params, datafeedRunner);
        task = spyDatafeedTask(task);
        datafeedRunner.run(task, false, handler);

        verify(auditor).error(JOB_ID, "Datafeed is encountering errors submitting data for analysis: non-stopping");
        assertThat(datafeedRunner.isRunning(task), is(true));
    }

    public void testStart_GivenNewlyCreatedJobLookBackAndRealtime() throws Exception {
        when(datafeedJob.runLookBack(anyLong(), anyLong())).thenReturn(1L);
        when(datafeedJob.runRealtime()).thenReturn(1L);

        Consumer<Exception> handler = mockConsumer();
        boolean cancelled = randomBoolean();
        StartDatafeedAction.DatafeedParams params = new StartDatafeedAction.DatafeedParams(DATAFEED_ID, 0L);
        DatafeedTask task = TransportStartDatafeedActionTests.createDatafeedTask(1, "type", "action", null, params, datafeedRunner);
        task = spyDatafeedTask(task);
        datafeedRunner.run(task, false, handler);

        verify(threadPool, times(2)).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);
        if (cancelled) {
            task.stop("test", StopDatafeedAction.DEFAULT_TIMEOUT);
            verify(handler).accept(null);
            assertThat(datafeedRunner.isRunning(task), is(false));
        } else {
            verify(threadPool, times(1)).schedule(any(), eq(new TimeValue(1)), any(Executor.class));
            assertThat(datafeedRunner.isRunning(task), is(true));
        }
    }

    public void testDatafeedTaskWaitsUntilJobIsOpened() {
        PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENING, tasksBuilder);
        ClusterState cs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()))
            .build();
        when(clusterService.state()).thenReturn(cs);

        Consumer<Exception> handler = mockConsumer();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        datafeedRunner.run(task, false, handler);

        // Verify datafeed has not started running yet as job is still opening
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);

        tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENING, tasksBuilder);
        addJobTask("another_job", "node_id", JobState.OPENED, tasksBuilder);
        ClusterState anotherJobCs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()))
            .build();

        capturedClusterStateListener.getValue().clusterChanged(new ClusterChangedEvent("_source", anotherJobCs, cs));

        // Still no run
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);

        tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENED, tasksBuilder);
        ClusterState.Builder jobOpenedCs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()));

        capturedClusterStateListener.getValue().clusterChanged(new ClusterChangedEvent("_source", jobOpenedCs.build(), anotherJobCs));

        // Now it should run as the job state changed to OPENED
        verify(threadPool, times(2)).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);
    }

    public void testDatafeedTaskWaitsUntilAutodetectCommunicatorIsOpen() {

        hasOpenAutodetectCommunicator.set(false);

        PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENED, tasksBuilder);
        ClusterState cs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()))
            .build();
        when(clusterService.state()).thenReturn(cs);

        Consumer<Exception> handler = mockConsumer();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        datafeedRunner.run(task, false, handler);

        // Verify datafeed has not started running yet as job doesn't have an open autodetect communicator
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);

        tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENED, tasksBuilder);
        addJobTask("another_job", "node_id", JobState.OPENED, tasksBuilder);
        ClusterState anotherJobCs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()))
            .build();

        capturedClusterStateListener.getValue().clusterChanged(new ClusterChangedEvent("_source", anotherJobCs, cs));

        // Still no run
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);

        hasOpenAutodetectCommunicator.set(true);

        capturedClusterStateListener.getValue().clusterChanged(new ClusterChangedEvent("_source", cs, anotherJobCs));

        // Now it should run as the autodetect communicator is open
        verify(threadPool, times(2)).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);
    }

    public void testDatafeedTaskWaitsUntilJobIsNotStale() {
        PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENED, tasksBuilder, true);
        ClusterState cs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()))
            .build();
        when(clusterService.state()).thenReturn(cs);

        Consumer<Exception> handler = mockConsumer();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        datafeedRunner.run(task, false, handler);

        // Verify datafeed has not started running yet as job is stale (i.e. even though opened it is part way through relocating)
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);

        tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENED, tasksBuilder, true);
        addJobTask("another_job", "node_id", JobState.OPENED, tasksBuilder);
        ClusterState anotherJobCs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()))
            .build();

        capturedClusterStateListener.getValue().clusterChanged(new ClusterChangedEvent("_source", anotherJobCs, cs));

        // Still no run
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);

        tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENED, tasksBuilder);
        ClusterState.Builder jobOpenedCs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()));

        capturedClusterStateListener.getValue().clusterChanged(new ClusterChangedEvent("_source", jobOpenedCs.build(), anotherJobCs));

        // Now it should run as the job state chanded to OPENED
        verify(threadPool, times(2)).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);
    }

    public void testDatafeedTaskStopsBecauseJobFailedWhileOpening() {
        PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENING, tasksBuilder);
        ClusterState cs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()))
            .build();
        when(clusterService.state()).thenReturn(cs);

        Consumer<Exception> handler = mockConsumer();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        datafeedRunner.run(task, false, handler);

        // Verify datafeed has not started running yet as job is still opening
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);

        tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.FAILED, tasksBuilder);
        ClusterState.Builder updatedCs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()));

        capturedClusterStateListener.getValue().clusterChanged(new ClusterChangedEvent("_source", updatedCs.build(), cs));

        // Verify task never run and got stopped
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);
        verify(task).stop("job_never_opened", TimeValue.timeValueSeconds(20));
    }

    public void testDatafeedGetsStoppedWhileWaitingForJobToOpen() {
        PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENING, tasksBuilder);
        ClusterState cs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()))
            .build();
        when(clusterService.state()).thenReturn(cs);

        Consumer<Exception> handler = mockConsumer();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        datafeedRunner.run(task, false, handler);

        // Verify datafeed has not started running yet as job is still opening
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);

        // Stop the datafeed
        datafeedRunner.stopDatafeed(task, "test", StopDatafeedAction.DEFAULT_TIMEOUT);

        // Update job state to opened
        tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENED, tasksBuilder);
        ClusterState.Builder updatedCs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()));

        capturedClusterStateListener.getValue().clusterChanged(new ClusterChangedEvent("_source", cs, updatedCs.build()));

        // Verify no datafeed was run
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);
    }

    public void testDatafeedGetsStoppedWhileStarting() {
        PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_ID, "node_id", JobState.OPENED, tasksBuilder);
        ClusterState cs = ClusterState.builder(clusterService.state())
            .metadata(new Metadata.Builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()))
            .build();
        when(clusterService.state()).thenReturn(cs);

        Consumer<Exception> handler = mockConsumer();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        when(task.getStoppedOrIsolated()).thenReturn(DatafeedTask.StoppedOrIsolated.STOPPED);
        datafeedRunner.run(task, false, handler);

        // Verify datafeed aborted after creating context but before doing anything else
        verify(datafeedContextProvider).buildDatafeedContext(eq(DATAFEED_ID), any());
        verify(datafeedJobBuilder, never()).build(any(), any(), any());
        verify(threadPool, never()).executor(MachineLearning.DATAFEED_THREAD_POOL_NAME);
    }

    public void testReassignmentShouldUseRetryActionFactory() {
        DatafeedRunner spyRunner = spy(datafeedRunner);
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        DatafeedRunner.UpdateDatafeedStateRetryableAction mockAction = mock(DatafeedRunner.UpdateDatafeedStateRetryableAction.class);
        doReturn(mockAction).when(spyRunner).createUpdateDatafeedStateRetryableAction(eq(task), any());
        Consumer<Exception> handler = mockConsumer();

        spyRunner.run(task, true, handler);

        verify(spyRunner).createUpdateDatafeedStateRetryableAction(eq(task), any());
        verify(mockAction).run();
        verify(task, never()).updatePersistentTaskState(eq(DatafeedState.STARTED), any());
    }

    public void testUserStartShouldNotUseRetryActionFactory() {
        DatafeedRunner spyRunner = spy(datafeedRunner);
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        Consumer<Exception> handler = mockConsumer();

        spyRunner.run(task, false, handler);

        verify(spyRunner, never()).createUpdateDatafeedStateRetryableAction(any(), any());
        verify(task).updatePersistentTaskState(eq(DatafeedState.STARTED), any());
    }

    public void testRecoverableStateUpdateFailureShouldRetryAndEventuallySucceed() {
        enableSynchronousRetryScheduling();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        AtomicInteger attempts = new AtomicInteger();
        doAnswer(invocationOnMock -> {
            ActionListener<PersistentTask<?>> listener = invocationOnMock.getArgument(1);
            if (attempts.incrementAndGet() == 1) {
                listener.onFailure(new MasterNotDiscoveredException());
            } else {
                listener.onResponse(mock(PersistentTask.class));
            }
            return null;
        }).when(task).updatePersistentTaskState(any(), any());

        AtomicBoolean succeeded = new AtomicBoolean(false);
        datafeedRunner.createUpdateDatafeedStateRetryableAction(task, ActionTestUtils.assertNoFailureListener(r -> succeeded.set(true)))
            .run();

        assertTrue(succeeded.get());
        assertEquals(2, attempts.get());
    }

    public void testIrrecoverableStateUpdateFailureShouldFailFast() {
        enableSynchronousRetryScheduling();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        doAnswer(invocationOnMock -> {
            ActionListener<PersistentTask<?>> listener = invocationOnMock.getArgument(1);
            listener.onFailure(new IllegalArgumentException("bad config"));
            return null;
        }).when(task).updatePersistentTaskState(any(), any());

        AtomicReference<Exception> failure = new AtomicReference<>();
        datafeedRunner.createUpdateDatafeedStateRetryableAction(task, ActionTestUtils.assertNoSuccessListener(failure::set)).run();

        assertTrue(failure.get() instanceof IllegalArgumentException);
        verify(task, times(1)).updatePersistentTaskState(eq(DatafeedState.STARTED), any());
    }

    public void testStoppedTaskStateUpdateFailureShouldCompleteGracefully() {
        enableSynchronousRetryScheduling();
        DatafeedTask task = createDatafeedTask(DATAFEED_ID, 0L, 60000L);
        when(task.getStoppedOrIsolated()).thenReturn(DatafeedTask.StoppedOrIsolated.NEITHER, DatafeedTask.StoppedOrIsolated.STOPPED);
        doAnswer(invocationOnMock -> {
            ActionListener<PersistentTask<?>> listener = invocationOnMock.getArgument(1);
            listener.onFailure(new MasterNotDiscoveredException());
            return null;
        }).when(task).updatePersistentTaskState(any(), any());

        Consumer<Exception> handler = mockConsumer();
        datafeedRunner.run(task, true, handler);

        verify(task, times(1)).updatePersistentTaskState(eq(DatafeedState.STARTED), any());
        ArgumentCaptor<Exception> failureCaptor = ArgumentCaptor.forClass(Exception.class);
        verify(handler).accept(failureCaptor.capture());
        assertNull(failureCaptor.getValue());
    }

    public void testRecoverableErrorShouldRetryDatafeedStateUpdate() {
        DatafeedTask task = mock(DatafeedTask.class);
        when(task.getStoppedOrIsolated()).thenReturn(DatafeedTask.StoppedOrIsolated.NEITHER);
        assertTrue(DatafeedRunner.shouldRetryDatafeedStateUpdate(task, new MasterNotDiscoveredException()));
    }

    public void testStoppedTaskShouldNotRetryDatafeedStateUpdate() {
        DatafeedTask task = mock(DatafeedTask.class);
        when(task.getStoppedOrIsolated()).thenReturn(DatafeedTask.StoppedOrIsolated.STOPPED);
        assertFalse(DatafeedRunner.shouldRetryDatafeedStateUpdate(task, new MasterNotDiscoveredException()));
    }

    public void testResourceNotFoundShouldNotRetryDatafeedStateUpdate() {
        DatafeedTask task = mock(DatafeedTask.class);
        when(task.getStoppedOrIsolated()).thenReturn(DatafeedTask.StoppedOrIsolated.NEITHER);
        assertFalse(DatafeedRunner.shouldRetryDatafeedStateUpdate(task, new org.elasticsearch.ResourceNotFoundException("gone")));
    }

    public static DatafeedConfig.Builder createDatafeedConfig(String datafeedId, String jobId) {
        DatafeedConfig.Builder datafeedConfig = new DatafeedConfig.Builder(datafeedId, jobId);
        datafeedConfig.setIndices(Collections.singletonList("myIndex"));
        return datafeedConfig;
    }

    public static Job.Builder createDatafeedJob() {
        AnalysisConfig.Builder acBuilder = new AnalysisConfig.Builder(
            Collections.singletonList(new Detector.Builder("metric", "field").build())
        );
        acBuilder.setBucketSpan(TimeValue.timeValueHours(1));
        acBuilder.setDetectors(Collections.singletonList(new Detector.Builder("metric", "field").build()));

        Job.Builder builder = new Job.Builder(JOB_ID);
        builder.setAnalysisConfig(acBuilder);
        builder.setDataDescription(new DataDescription.Builder());
        builder.setCreateTime(new Date());
        return builder;
    }

    @SuppressWarnings("unchecked")
    private static DatafeedTask createDatafeedTask(String datafeedId, long startTime, Long endTime) {
        DatafeedTask task = mock(DatafeedTask.class);
        final DatafeedTask.StoppedOrIsolated stoppedOrIsolated = DatafeedTask.StoppedOrIsolated.NEITHER;
        when(task.getDatafeedId()).thenReturn(datafeedId);
        when(task.getDatafeedStartTime()).thenReturn(startTime);
        when(task.getEndTime()).thenReturn(endTime);
        doAnswer(invocationOnMock -> {
            ActionListener<PersistentTask<?>> listener = (ActionListener<PersistentTask<?>>) invocationOnMock.getArguments()[1];
            listener.onResponse(mock(PersistentTask.class));
            return null;
        }).when(task).updatePersistentTaskState(any(), any());
        when(task.getStoppedOrIsolated()).thenReturn(stoppedOrIsolated);
        doAnswer(invocationOnMock -> {
            Runnable runnable = (Runnable) invocationOnMock.getArguments()[0];
            runnable.run();
            return stoppedOrIsolated;
        }).when(task).executeIfNotStoppedOrIsolated(any(Runnable.class));
        return task;
    }

    @SuppressWarnings("unchecked")
    private Consumer<Exception> mockConsumer() {
        return mock(Consumer.class);
    }

    private void enableSynchronousRetryScheduling() {
        when(threadPool.generic()).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        when(threadPool.schedule(any(Runnable.class), any(TimeValue.class), any(Executor.class))).thenAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return mock(Scheduler.Cancellable.class);
        });
    }

    @SuppressWarnings("unchecked")
    private DatafeedTask spyDatafeedTask(DatafeedTask task) {
        task = spy(task);
        doAnswer(invocationOnMock -> {
            ActionListener<PersistentTask<?>> listener = (ActionListener<PersistentTask<?>>) invocationOnMock.getArguments()[1];
            listener.onResponse(mock(PersistentTask.class));
            return null;
        }).when(task).updatePersistentTaskState(any(), any());
        return task;
    }

    private void givenDatafeedHasNeverRunBefore(Job job, DatafeedConfig datafeed) {
        doAnswer(invocationOnMock -> {
            ActionListener<DatafeedContext> datafeedContextListener = invocationOnMock.getArgument(1);
            datafeedContextListener.onResponse(
                new DatafeedContext(datafeed, job, new RestartTimeInfo(null, null, false), new DatafeedTimingStats(job.getId()))
            );
            return null;
        }).when(datafeedContextProvider).buildDatafeedContext(eq(DATAFEED_ID), any());
    }
}
