/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml;

import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.transport.TransportAddress;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ml.MlConfigVersion;
import org.elasticsearch.xpack.core.ml.MlTasks;
import org.elasticsearch.xpack.core.ml.action.OpenJobAction;
import org.elasticsearch.xpack.core.ml.action.StartDataFrameAnalyticsAction;
import org.elasticsearch.xpack.core.ml.action.StartDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.StartTrainedModelDeploymentTaskParamsTests;
import org.elasticsearch.xpack.core.ml.dataframe.DataFrameAnalyticsState;
import org.elasticsearch.xpack.core.ml.dataframe.DataFrameAnalyticsTaskState;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingInfo;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingState;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignment;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignmentMetadata;
import org.elasticsearch.xpack.core.ml.job.config.JobState;
import org.elasticsearch.xpack.core.ml.job.config.JobTaskState;
import org.elasticsearch.xpack.core.ml.job.snapshot.upgrade.SnapshotUpgradeState;
import org.elasticsearch.xpack.core.ml.job.snapshot.upgrade.SnapshotUpgradeTaskParams;
import org.elasticsearch.xpack.core.ml.job.snapshot.upgrade.SnapshotUpgradeTaskState;
import org.elasticsearch.xpack.ml.datafeed.DatafeedRunner;
import org.elasticsearch.xpack.ml.dataframe.DataFrameAnalyticsManager;
import org.elasticsearch.xpack.ml.job.process.autodetect.AutodetectProcessManager;
import org.elasticsearch.xpack.ml.process.MlController;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.net.InetAddress;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.elasticsearch.persistent.PersistentTasksCustomMetadata.INITIAL_ASSIGNMENT;
import static org.elasticsearch.xpack.ml.MlLifeCycleService.MAX_GRACEFUL_SHUTDOWN_TIME;
import static org.elasticsearch.xpack.ml.MlLifeCycleService.VACATE_IN_FLIGHT_TIMEOUT;
import static org.elasticsearch.xpack.ml.MlLifeCycleService.VACATE_NODE_STALE_TIMEOUT;
import static org.elasticsearch.xpack.ml.MlLifeCycleService.VACATE_RECHECK_INTERVAL;
import static org.elasticsearch.xpack.ml.MlLifeCycleService.isNodeSafeToShutdown;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class MlLifeCycleServiceTests extends ESTestCase {

    private static final String REASON = "previously assigned node [node-2-name] is shutting down";

    private ClusterService clusterService;
    private DatafeedRunner datafeedRunner;
    private MlController mlController;
    private AutodetectProcessManager autodetectProcessManager;
    private DataFrameAnalyticsManager analyticsManager;
    private MlMemoryTracker memoryTracker;
    private ThreadPool threadPool;

    @Before
    public void setupMocks() {
        clusterService = mock(ClusterService.class);
        datafeedRunner = mock(DatafeedRunner.class);
        mlController = mock(MlController.class);
        autodetectProcessManager = mock(AutodetectProcessManager.class);
        analyticsManager = mock(DataFrameAnalyticsManager.class);
        memoryTracker = mock(MlMemoryTracker.class);
        threadPool = mock(ThreadPool.class);
        when(threadPool.schedule(any(), any(), any())).thenReturn(mock(Scheduler.ScheduledCancellable.class));
        givenSettings(false, MachineLearning.CONCURRENT_JOB_ALLOCATIONS.getDefault(Settings.EMPTY));
    }

    public void testIsNodeSafeToShutdown() {
        PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder();

        tasksBuilder.addTask(
            MlTasks.jobTaskId("job-1"),
            MlTasks.JOB_TASK_NAME,
            new OpenJobAction.JobParams("job-1"),
            new PersistentTasksCustomMetadata.Assignment(
                "node-1",
                PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                "test assignment"
            )
        );
        tasksBuilder.addTask(
            MlTasks.datafeedTaskId("df1"),
            MlTasks.DATAFEED_TASK_NAME,
            new StartDatafeedAction.DatafeedParams("df1", 0L),
            new PersistentTasksCustomMetadata.Assignment(
                "node-1",
                PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                "test assignment"
            )
        );
        tasksBuilder.addTask(
            MlTasks.dataFrameAnalyticsTaskId("job-2"),
            MlTasks.DATA_FRAME_ANALYTICS_TASK_NAME,
            new StartDataFrameAnalyticsAction.TaskParams("foo-2", MlConfigVersion.CURRENT, true),
            new PersistentTasksCustomMetadata.Assignment(
                "node-2",
                PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                "test assignment"
            )
        );
        tasksBuilder.addTask(
            MlTasks.snapshotUpgradeTaskId("job-3", "snapshot-3"),
            MlTasks.JOB_SNAPSHOT_UPGRADE_TASK_NAME,
            new SnapshotUpgradeTaskParams("job-3", "snapshot-3"),
            new PersistentTasksCustomMetadata.Assignment(
                "node-3",
                PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                "test assignment"
            )
        );

        Metadata metadata = Metadata.builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()).build();
        ClusterState clusterState = ClusterState.builder(ClusterState.EMPTY_STATE).metadata(metadata).build();

        Instant shutdownStartTime = Instant.now();

        // We might be asked if it's safe to shut down immediately after being asked to shut down
        Clock clock = Clock.fixed(shutdownStartTime, ZoneId.systemDefault());
        assertThat(isNodeSafeToShutdown("node-1", clusterState, shutdownStartTime, clock), is(false)); // has AD job
        assertThat(isNodeSafeToShutdown("node-2", clusterState, shutdownStartTime, clock), is(true)); // has DFA job
        assertThat(isNodeSafeToShutdown("node-3", clusterState, shutdownStartTime, clock), is(false)); // has snapshot upgrade
        assertThat(isNodeSafeToShutdown("node-4", clusterState, shutdownStartTime, clock), is(true)); // has no ML tasks

        // Results should also be the same if we're asked if it's safe to shut down before being asked to shut down
        assertThat(isNodeSafeToShutdown("node-1", clusterState, null, Clock.systemUTC()), is(false)); // has AD job
        assertThat(isNodeSafeToShutdown("node-2", clusterState, null, Clock.systemUTC()), is(true)); // has DFA job
        assertThat(isNodeSafeToShutdown("node-3", clusterState, null, Clock.systemUTC()), is(false)); // has snapshot upgrade
        assertThat(isNodeSafeToShutdown("node-4", clusterState, null, Clock.systemUTC()), is(true)); // has no ML tasks

        // Results should still be the same 1 minute into shutdown
        clock = Clock.fixed(clock.instant().plus(Duration.ofMinutes(1)), ZoneId.systemDefault());
        assertThat(isNodeSafeToShutdown("node-1", clusterState, shutdownStartTime, clock), is(false)); // has AD job
        assertThat(isNodeSafeToShutdown("node-2", clusterState, shutdownStartTime, clock), is(true)); // has DFA job
        assertThat(isNodeSafeToShutdown("node-3", clusterState, shutdownStartTime, clock), is(false)); // has snapshot upgrade
        assertThat(isNodeSafeToShutdown("node-4", clusterState, shutdownStartTime, clock), is(true)); // has no ML tasks

        // After the timeout we should always report it's safe to shut down
        clock = Clock.fixed(clock.instant().plus(MAX_GRACEFUL_SHUTDOWN_TIME), ZoneId.systemDefault());
        assertThat(isNodeSafeToShutdown("node-1", clusterState, shutdownStartTime, clock), is(true)); // has AD job
        assertThat(isNodeSafeToShutdown("node-2", clusterState, shutdownStartTime, clock), is(true)); // has DFA job
        assertThat(isNodeSafeToShutdown("node-3", clusterState, shutdownStartTime, clock), is(true)); // has snapshot upgrade
        assertThat(isNodeSafeToShutdown("node-4", clusterState, shutdownStartTime, clock), is(true)); // has no ML tasks
    }

    public void testIsNodeSafeToShutdownGivenFailedTasks() {
        PersistentTasksCustomMetadata.Builder tasksBuilder = PersistentTasksCustomMetadata.builder();

        tasksBuilder.addTask(
            MlTasks.jobTaskId("job-1"),
            MlTasks.JOB_TASK_NAME,
            new OpenJobAction.JobParams("job-1"),
            new PersistentTasksCustomMetadata.Assignment(
                "node-1",
                PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                "test assignment"
            )
        );
        tasksBuilder.updateTaskState(MlTasks.jobTaskId("job-1"), new JobTaskState(JobState.FAILED, 1, "testing", Instant.now()));
        tasksBuilder.addTask(
            MlTasks.dataFrameAnalyticsTaskId("job-2"),
            MlTasks.DATA_FRAME_ANALYTICS_TASK_NAME,
            new StartDataFrameAnalyticsAction.TaskParams("foo-2", MlConfigVersion.CURRENT, true),
            new PersistentTasksCustomMetadata.Assignment(
                "node-2",
                PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                "test assignment"
            )
        );
        tasksBuilder.updateTaskState(
            MlTasks.dataFrameAnalyticsTaskId("job-2"),
            new DataFrameAnalyticsTaskState(DataFrameAnalyticsState.FAILED, 2, "testing", Instant.now())
        );
        tasksBuilder.addTask(
            MlTasks.snapshotUpgradeTaskId("job-3", "snapshot-3"),
            MlTasks.JOB_SNAPSHOT_UPGRADE_TASK_NAME,
            new SnapshotUpgradeTaskParams("job-3", "snapshot-3"),
            new PersistentTasksCustomMetadata.Assignment(
                "node-3",
                PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                "test assignment"
            )
        );
        tasksBuilder.updateTaskState(
            MlTasks.snapshotUpgradeTaskId("job-3", "snapshot-3"),
            new SnapshotUpgradeTaskState(SnapshotUpgradeState.FAILED, 3, "testing")
        );

        Metadata metadata = Metadata.builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasksBuilder.build()).build();
        ClusterState clusterState = ClusterState.builder(ClusterState.EMPTY_STATE).metadata(metadata).build();

        // For these tests it shouldn't matter when shutdown started or what the time is now, because it's always safe to shut down
        Instant shutdownStartTime = randomFrom(Instant.now(), null);
        Clock clock = Clock.fixed(randomFrom(Instant.now(), Instant.now().plus(Duration.ofDays(1))), ZoneId.systemDefault());
        assertThat(isNodeSafeToShutdown("node-1", clusterState, shutdownStartTime, clock), is(true)); // has failed AD job
        assertThat(isNodeSafeToShutdown("node-2", clusterState, shutdownStartTime, clock), is(true)); // has failed DFA job
        assertThat(isNodeSafeToShutdown("node-3", clusterState, shutdownStartTime, clock), is(true)); // has failed snapshot upgrade
        assertThat(isNodeSafeToShutdown("node-4", clusterState, shutdownStartTime, clock), is(true)); // has no ML tasks
    }

    public void testIsNodeSafeToShutdownReturnsFalseWhenStartingDeploymentExists() {
        String nodeId = "node-1";
        ClusterState currentState = ClusterState.builder(new ClusterName("test"))
            .metadata(
                Metadata.builder()
                    .putCustom(
                        TrainedModelAssignmentMetadata.NAME,
                        TrainedModelAssignmentMetadata.Builder.empty()
                            .addNewAssignment(
                                "1",
                                TrainedModelAssignment.Builder.empty(StartTrainedModelDeploymentTaskParamsTests.createRandom(), null)
                                    .addRoutingEntry(nodeId, new RoutingInfo(1, 1, RoutingState.STARTING, ""))
                            )
                            .build()
                    )
                    .build()
            )
            .build();

        Clock clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

        assertFalse(isNodeSafeToShutdown("node-1", currentState, null, clock));
    }

    public void testIsNodeSafeToShutdownReturnsFalseWhenStoppingAndStoppedDeploymentsExist() {
        String nodeId = "node-1";
        ClusterState currentState = ClusterState.builder(new ClusterName("test"))
            .metadata(
                Metadata.builder()
                    .putCustom(
                        TrainedModelAssignmentMetadata.NAME,
                        TrainedModelAssignmentMetadata.Builder.empty()
                            .addNewAssignment(
                                "1",
                                TrainedModelAssignment.Builder.empty(StartTrainedModelDeploymentTaskParamsTests.createRandom(), null)
                                    .addRoutingEntry(nodeId, new RoutingInfo(1, 1, RoutingState.STOPPED, ""))
                            )
                            .addNewAssignment(
                                "2",
                                TrainedModelAssignment.Builder.empty(StartTrainedModelDeploymentTaskParamsTests.createRandom(), null)
                                    .addRoutingEntry(nodeId, new RoutingInfo(1, 1, RoutingState.STOPPING, ""))
                            )
                            .build()
                    )
                    .build()
            )
            .build();

        Clock clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

        assertFalse(isNodeSafeToShutdown("node-1", currentState, null, clock));
    }

    public void testIsNodeSafeToShutdownReturnsTrueWhenStoppedDeploymentsExist() {
        String nodeId = "node-1";
        ClusterState currentState = ClusterState.builder(new ClusterName("test"))
            .metadata(
                Metadata.builder()
                    .putCustom(
                        TrainedModelAssignmentMetadata.NAME,
                        TrainedModelAssignmentMetadata.Builder.empty()
                            .addNewAssignment(
                                "1",
                                TrainedModelAssignment.Builder.empty(StartTrainedModelDeploymentTaskParamsTests.createRandom(), null)
                                    .addRoutingEntry(nodeId, new RoutingInfo(1, 1, RoutingState.STOPPED, ""))
                            )
                            .addNewAssignment(
                                "2",
                                TrainedModelAssignment.Builder.empty(StartTrainedModelDeploymentTaskParamsTests.createRandom(), null)
                                    .addRoutingEntry(nodeId, new RoutingInfo(1, 1, RoutingState.STOPPED, ""))
                            )
                            .build()
                    )
                    .build()
            )
            .build();

        Clock clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

        assertThat(isNodeSafeToShutdown("node-1", currentState, null, clock), is(true));
    }

    public void testSignalGracefulShutdownIncludingLocalNode() {

        MlLifeCycleService mlLifeCycleService = new MlLifeCycleService(
            clusterService,
            threadPool,
            datafeedRunner,
            mlController,
            autodetectProcessManager,
            analyticsManager,
            memoryTracker
        );

        // Local node is node-2 here
        DiscoveryNodes.Builder nodesBuilder = DiscoveryNodes.builder()
            .add(
                DiscoveryNodeUtils.create(
                    "node-1-name",
                    "node-1",
                    new TransportAddress(InetAddress.getLoopbackAddress(), 9300),
                    Collections.emptyMap(),
                    DiscoveryNodeRole.roles()
                )
            )
            .add(
                DiscoveryNodeUtils.create(
                    "node-2-name",
                    "node-2",
                    new TransportAddress(InetAddress.getLoopbackAddress(), 9301),
                    Collections.emptyMap(),
                    DiscoveryNodeRole.roles()
                )
            )
            .add(
                DiscoveryNodeUtils.create(
                    "node-3-name",
                    "node-3",
                    new TransportAddress(InetAddress.getLoopbackAddress(), 9302),
                    Collections.emptyMap(),
                    DiscoveryNodeRole.roles()
                )
            )
            .masterNodeId("node-1")
            .localNodeId("node-2");
        ClusterState clusterState = ClusterState.builder(ClusterState.EMPTY_STATE).nodes(nodesBuilder).build();

        Collection<String> shutdownNodeIds = randomBoolean()
            ? Collections.singleton("node-2")
            : Arrays.asList("node-1", "node-2", "node-3");

        final Clock clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());
        mlLifeCycleService.signalGracefulShutdown(clusterState, shutdownNodeIds, clock);
        assertThat(mlLifeCycleService.getShutdownStartTime("node-2"), is(clock.instant()));

        verify(datafeedRunner).vacateAllDatafeedsOnThisNode("previously assigned node [node-2-name] is shutting down");
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode();
        verifyNoMoreInteractions(datafeedRunner, mlController, autodetectProcessManager, analyticsManager, memoryTracker);

        // Calling the method again should not advance the start time
        Clock advancedClock = Clock.fixed(clock.instant().plus(Duration.ofMinutes(1)), ZoneId.systemDefault());
        mlLifeCycleService.signalGracefulShutdown(clusterState, shutdownNodeIds, advancedClock);
        assertThat(mlLifeCycleService.getShutdownStartTime("node-2"), is(clock.instant()));
    }

    public void testSignalGracefulShutdownExcludingLocalNode() {

        MlLifeCycleService mlLifeCycleService = new MlLifeCycleService(
            clusterService,
            threadPool,
            datafeedRunner,
            mlController,
            autodetectProcessManager,
            analyticsManager,
            memoryTracker
        );

        // Local node is node-2 here
        DiscoveryNodes.Builder nodesBuilder = DiscoveryNodes.builder()
            .add(
                DiscoveryNodeUtils.create(
                    "node-1-name",
                    "node-1",
                    new TransportAddress(InetAddress.getLoopbackAddress(), 9300),
                    Collections.emptyMap(),
                    DiscoveryNodeRole.roles()
                )
            )
            .add(
                DiscoveryNodeUtils.create(
                    "node-2-name",
                    "node-2",
                    new TransportAddress(InetAddress.getLoopbackAddress(), 9301),
                    Collections.emptyMap(),
                    DiscoveryNodeRole.roles()
                )
            )
            .add(
                DiscoveryNodeUtils.create(
                    "node-3-name",
                    "node-3",
                    new TransportAddress(InetAddress.getLoopbackAddress(), 9302),
                    Collections.emptyMap(),
                    DiscoveryNodeRole.roles()
                )
            )
            .masterNodeId("node-1")
            .localNodeId("node-2");
        ClusterState clusterState = ClusterState.builder(ClusterState.EMPTY_STATE).nodes(nodesBuilder).build();

        Collection<String> shutdownNodeIds = randomBoolean() ? Collections.singleton("node-1") : Arrays.asList("node-1", "node-3");

        final Clock clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());
        mlLifeCycleService.signalGracefulShutdown(clusterState, shutdownNodeIds, clock);
        // The local node, node-2, is definitely not shutting down, but we should have still recorded
        // what time node-1 started shutting down, as we may get asked about it later
        assertThat(mlLifeCycleService.getShutdownStartTime("node-2"), nullValue());
        assertThat(mlLifeCycleService.getShutdownStartTime("node-1"), is(clock.instant()));

        verifyNoMoreInteractions(datafeedRunner, mlController, autodetectProcessManager, analyticsManager, memoryTracker);
    }

    public void testAutoLimitShouldHoldNextJobsUntilVacatedJobsOpenElsewhere() {
        MlLifeCycleService service = createService(2);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-1", "job-2"));
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        Instant now = Instant.now();

        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        addJob(tasks, "job-3", "node-2", JobState.OPENED);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(now));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Consumer<String>> beforeVacating = ArgumentCaptor.forClass(Consumer.class);
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(2), beforeVacating.capture());
        beforeVacating.getValue().accept("job-1");
        verify(datafeedRunner).vacateDatafeedOfJob("job-1", REASON);

        // job-1 is opening on node-3 and job-2 waits for assignment: both still count.
        tasks = PersistentTasksCustomMetadata.builder();
        addRelocatingJob(tasks, "job-1", "node-3");
        addRelocatingJob(tasks, "job-2", null);
        addJob(tasks, "job-3", "node-2", JobState.OPENED);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(now.plusSeconds(10)));
        verify(autodetectProcessManager, times(1)).vacateOpenJobsOnThisNode(anyInt(), any());

        when(autodetectProcessManager.vacateOpenJobsOnThisNode(eq(1), any())).thenReturn(List.of("job-3"));
        tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-3", JobState.OPENED);
        addRelocatingJob(tasks, "job-2", null);
        addJob(tasks, "job-3", "node-2", JobState.OPENED);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(now.plusSeconds(20)));
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(1), any());
        verify(datafeedRunner, never()).vacateAllDatafeedsOnThisNode(anyString());
    }

    public void testVacatingJobGivenFailedStateShouldFreeItsSlot() {
        PersistentTasksCustomMetadata.Builder next = PersistentTasksCustomMetadata.builder();
        addJob(next, "job-1", "node-2", JobState.FAILED);
        addJob(next, "job-2", "node-2", JobState.OPENED);
        assertVacatingJobOneFreesSlot(next, Duration.ZERO);
    }

    public void testVacatingJobGivenTaskRemovedShouldFreeItsSlot() {
        PersistentTasksCustomMetadata.Builder next = PersistentTasksCustomMetadata.builder();
        addJob(next, "job-2", "node-2", JobState.OPENED);
        assertVacatingJobOneFreesSlot(next, Duration.ZERO);
    }

    public void testVacatingJobGivenAwaitingUpgradeShouldFreeItsSlot() {
        PersistentTasksCustomMetadata.Builder next = PersistentTasksCustomMetadata.builder();
        next.addTask(MlTasks.jobTaskId("job-1"), MlTasks.JOB_TASK_NAME, new OpenJobAction.JobParams("job-1"), MlTasks.AWAITING_UPGRADE);
        addJob(next, "job-2", "node-2", JobState.OPENED);
        assertVacatingJobOneFreesSlot(next, Duration.ZERO);
    }

    public void testVacatingJobGivenNotOpenedWithinTimeoutShouldFreeItsSlot() {
        PersistentTasksCustomMetadata.Builder next = PersistentTasksCustomMetadata.builder();
        addRelocatingJob(next, "job-1", null);
        addJob(next, "job-2", "node-2", JobState.OPENED);
        assertVacatingJobOneFreesSlot(next, VACATE_IN_FLIGHT_TIMEOUT);
    }

    public void testVacatingJobGivenStillOnThisNodeJustBeforeTimeoutShouldKeepItsSlot() {
        MlLifeCycleService service = createService(1);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-1"));
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        Instant now = Instant.now();

        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(now));
        Instant justBeforeTimeout = now.plus(VACATE_IN_FLIGHT_TIMEOUT).minusSeconds(1);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(justBeforeTimeout));

        verify(autodetectProcessManager, times(1)).vacateOpenJobsOnThisNode(anyInt(), any());
    }

    public void testShutdownMarkerRemovedShouldStopVacatingAndCancelRecheck() {
        MlLifeCycleService service = createService(1);
        Scheduler.ScheduledCancellable recheck = mock(Scheduler.ScheduledCancellable.class);
        when(threadPool.schedule(any(), any(), any())).thenReturn(recheck);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-1"));
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        ClusterState state = stateWithLocalNode2(tasks);
        Clock clock = fixedClock(Instant.now());

        service.signalGracefulShutdown(state, List.of("node-2"), clock);
        verify(threadPool).schedule(any(), eq(VACATE_RECHECK_INTERVAL), any());

        service.signalGracefulShutdown(state, List.of("node-1"), clock);
        verify(recheck).cancel();
        verify(autodetectProcessManager, times(1)).vacateOpenJobsOnThisNode(anyInt(), any());

        // A new marker starts a new drain with a full set of slots.
        service.signalGracefulShutdown(state, List.of("node-2"), clock);
        verify(autodetectProcessManager, times(2)).vacateOpenJobsOnThisNode(eq(1), any());
    }

    public void testNoJobsLeftToVacateShouldKeepDatafeedsOfOtherJobsRunningWithoutRecheck() {
        MlLifeCycleService service = createService(2);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-1"));
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(0);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);

        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(Instant.now()));

        verify(datafeedRunner, never()).vacateAllDatafeedsOnThisNode(anyString());
        verify(threadPool, never()).schedule(any(), any(), any());
    }

    public void testRecheckGivenJobsStillHeldShouldRunAnotherVacatePass() {
        MlLifeCycleService service = createService(1);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-1"));
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(Instant.now()));
        ArgumentCaptor<Runnable> recheck = ArgumentCaptor.forClass(Runnable.class);
        verify(threadPool).schedule(recheck.capture(), eq(VACATE_RECHECK_INTERVAL), any());

        PersistentTasksCustomMetadata.Builder next = PersistentTasksCustomMetadata.builder();
        addJob(next, "job-1", "node-3", JobState.OPENED);
        addJob(next, "job-2", "node-2", JobState.OPENED);
        when(clusterService.state()).thenReturn(withShutdownMarkers(stateWithLocalNode2(next), "node-2"));
        recheck.getValue().run();

        verify(autodetectProcessManager, times(2)).vacateOpenJobsOnThisNode(eq(1), any());
    }

    public void testRecheckGivenMarkerRemovedFromItsStateShouldNotVacate() {
        MlLifeCycleService service = createService(1);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-1"));
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(Instant.now()));
        ArgumentCaptor<Runnable> recheck = ArgumentCaptor.forClass(Runnable.class);
        verify(threadPool).schedule(recheck.capture(), eq(VACATE_RECHECK_INTERVAL), any());

        // job-1 has opened elsewhere, which frees the slot, but the marker for node-2 is gone.
        PersistentTasksCustomMetadata.Builder next = PersistentTasksCustomMetadata.builder();
        addJob(next, "job-1", "node-3", JobState.OPENED);
        addJob(next, "job-2", "node-2", JobState.OPENED);
        when(clusterService.state()).thenReturn(stateWithLocalNode2(next));
        recheck.getValue().run();

        verify(autodetectProcessManager, times(1)).vacateOpenJobsOnThisNode(anyInt(), any());
        assertThat(service.getShutdownStartTime("node-2"), nullValue());
    }

    public void testFirstRankedNodeHoldingOnlyVacatingJobShouldNotStarveSecondNodeBeyondStaleTimeout() {
        // node-2 ranks first but only holds a job that is already vacating, so it cannot use the single free slot.
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-2", "node-2", JobState.CLOSING);
        addJob(tasks, "job-3", "node-3", JobState.OPENED);
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        MlLifeCycleService service = createService(1);
        ClusterState state = withMlNode4(stateWithLocalNode(tasks, "node-3"));
        Instant now = Instant.now();

        service.signalGracefulShutdown(state, List.of("node-2", "node-3"), fixedClock(now));
        service.signalGracefulShutdown(state, List.of("node-2", "node-3"), fixedClock(now.plus(VACATE_NODE_STALE_TIMEOUT).minusSeconds(1)));
        verify(autodetectProcessManager, never()).vacateOpenJobsOnThisNode(anyInt(), any());

        service.signalGracefulShutdown(state, List.of("node-2", "node-3"), fixedClock(now.plus(VACATE_NODE_STALE_TIMEOUT)));
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(1), any());
    }

    public void testStaleNodeTimeoutShouldBeBetweenInFlightTimeoutAndGracefulShutdownCutoff() {
        assertThat(VACATE_NODE_STALE_TIMEOUT, greaterThan(VACATE_IN_FLIGHT_TIMEOUT));
        assertThat(VACATE_NODE_STALE_TIMEOUT, lessThan(MAX_GRACEFUL_SHUTDOWN_TIME));
    }

    public void testVacatedJobsGivenDatafeedFinishedStartingLaterShouldVacateItOnNextPass() {
        MlLifeCycleService service = createService(2);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-1"));
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        Instant now = Instant.now();

        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(now));
        verify(datafeedRunner).vacateDatafeedsOfJobs(Set.of(), REASON);

        // The datafeed of job-1 was not registered in the runner yet during the first pass. Once it is, the next pass
        // must vacate it even though job-1 already opens on another node.
        tasks = PersistentTasksCustomMetadata.builder();
        addRelocatingJob(tasks, "job-1", "node-3");
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(now.plusSeconds(10)));
        verify(datafeedRunner).vacateDatafeedsOfJobs(Set.of("job-1"), REASON);
    }

    public void testNodeShouldNotHaveMoreVacatingJobsThanItsPartOfTheLimit() {
        // One receiving node with 2 slots and 2 draining nodes. A vacated job stays OPENED until its state is persisted,
        // so node-3 cannot see the job that node-2 is closing and must not be counted on to hold node-2 back.
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-2a", "node-2", JobState.OPENED);
        addJob(tasks, "job-2b", "node-2", JobState.OPENED);
        addJob(tasks, "job-3a", "node-3", JobState.OPENED);
        addJob(tasks, "job-3b", "node-3", JobState.OPENED);
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-2a"));
        MlLifeCycleService service = createService(2);
        ClusterState state = withMlNode4(stateWithLocalNode(tasks, "node-2"));
        Instant now = Instant.now();

        service.signalGracefulShutdown(state, List.of("node-2", "node-3"), fixedClock(now));
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(1), any());

        // job-2a is still closing on this node and the cluster state shows one free slot, which belongs to node-3.
        service.signalGracefulShutdown(state, List.of("node-2", "node-3"), fixedClock(now.plusSeconds(1)));
        verify(autodetectProcessManager, times(1)).vacateOpenJobsOnThisNode(anyInt(), any());
    }

    public void testNodeWaitingBehindFullSlotsShouldNotBeDroppedWhenInFlightJobsTimeOut() {
        // node-4 is the only receiving node, with 2 slots, and both are held by jobs that cannot open.
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-2a", "node-2", JobState.OPENED);
        addJob(tasks, "job-2b", "node-2", JobState.OPENED);
        addJob(tasks, "job-3a", "node-3", JobState.OPENED);
        addJob(tasks, "job-3b", "node-3", JobState.OPENED);
        addRelocatingJob(tasks, "job-9", null);
        addRelocatingJob(tasks, "job-10", null);
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        MlLifeCycleService service = createService(2);
        ClusterState state = withMlNode4(stateWithLocalNode(tasks, "node-3"));
        Instant now = Instant.now();

        service.signalGracefulShutdown(state, List.of("node-2", "node-3"), fixedClock(now));
        verify(autodetectProcessManager, never()).vacateOpenJobsOnThisNode(anyInt(), any());

        // The in-flight jobs time out and free both slots. Neither draining node has changed its job count, but each
        // must still take half of them. Treating the other node as stale would let every node take both.
        service.signalGracefulShutdown(state, List.of("node-2", "node-3"), fixedClock(now.plus(VACATE_IN_FLIGHT_TIMEOUT)));
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(1), any());
        verify(autodetectProcessManager, never()).vacateOpenJobsOnThisNode(eq(2), any());
    }

    public void testStateOlderThanAppliedOneShouldBeSkipped() {
        MlLifeCycleService service = createService(1);
        Scheduler.ScheduledCancellable recheck = mock(Scheduler.ScheduledCancellable.class);
        when(threadPool.schedule(any(), any(), any())).thenReturn(recheck);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-1"));
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        Instant now = Instant.now();
        ClusterState newer = ClusterState.builder(stateWithLocalNode2(tasks)).version(5).build();
        service.signalGracefulShutdown(newer, List.of("node-2"), fixedClock(now));
        verify(autodetectProcessManager, times(1)).vacateOpenJobsOnThisNode(eq(1), any());

        // The older state has no shutdown marker, which must not cancel the drain that a newer state started.
        ClusterState older = ClusterState.builder(stateWithLocalNode2(tasks)).version(4).build();
        service.signalGracefulShutdown(older, List.of("node-1"), fixedClock(now.plusSeconds(1)));

        verify(recheck, never()).cancel();
        verify(autodetectProcessManager, times(1)).vacateOpenJobsOnThisNode(anyInt(), any());
    }

    public void testIsNodeSafeToShutdownGivenLimitOffShouldTimeOutFromShutdownStart() {
        MlLifeCycleService service = createServiceWithoutLimit();
        Instant start = Instant.now().minus(MAX_GRACEFUL_SHUTDOWN_TIME).minusSeconds(60);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-3", JobState.OPENED);
        addJob(tasks, "job-2", "node-3", JobState.OPENED);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-3"), fixedClock(start));

        // A job left a minute ago. With the limit on this would restart the timeout.
        tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-2", "node-3", JobState.OPENED);
        ClusterState state = stateWithLocalNode2(tasks);
        service.signalGracefulShutdown(state, List.of("node-3"), fixedClock(Instant.now().minusSeconds(60)));
        when(clusterService.state()).thenReturn(state);

        assertThat(service.isNodeSafeToShutdown("node-3"), is(true));
    }

    public void testIsNodeSafeToShutdownGivenSlowProgressShouldTimeOutFromLastProgress() {
        MlLifeCycleService service = createServiceWithoutLimit();
        Instant start = Instant.now();
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-3", JobState.OPENED);
        addJob(tasks, "job-2", "node-3", JobState.OPENED);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-3"), fixedClock(start));

        Instant progress = start.plus(Duration.ofMinutes(9));
        tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-2", "node-3", JobState.OPENED);
        ClusterState state = stateWithLocalNode2(tasks);
        service.signalGracefulShutdown(state, List.of("node-3"), fixedClock(progress));

        assertThat(service.getShutdownStartTime("node-3"), is(start));
        Instant lastProgress = service.getLastProgressTime("node-3");
        assertThat(lastProgress, is(progress));
        Clock pastStartTimeout = fixedClock(start.plus(MAX_GRACEFUL_SHUTDOWN_TIME).plusSeconds(1));
        assertThat(isNodeSafeToShutdown("node-3", state, lastProgress, pastStartTimeout), is(false));
        Clock atProgressTimeout = fixedClock(progress.plus(MAX_GRACEFUL_SHUTDOWN_TIME));
        assertThat(isNodeSafeToShutdown("node-3", state, lastProgress, atProgressTimeout), is(false));
        Clock pastProgressTimeout = fixedClock(progress.plus(MAX_GRACEFUL_SHUTDOWN_TIME).plusSeconds(1));
        assertThat(isNodeSafeToShutdown("node-3", state, lastProgress, pastProgressTimeout), is(true));
    }

    public void testRelocatingJobsFromOtherShuttingDownNodesShouldCountTowardLimit() {
        MlLifeCycleService service = createService(2);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-1"));
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        Instant now = Instant.now();

        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-3", JobState.OPENED);
        addRelocatingJob(tasks, "job-3", null);
        addRelocatingJob(tasks, "job-4", "node-4");
        // Neither a job that never opened before nor an open job on a node that stays counts.
        addJob(tasks, "job-5", null, null);
        addJob(tasks, "job-6", "node-4", JobState.OPENED);
        service.signalGracefulShutdown(withMlNode4(stateWithLocalNode(tasks, "node-2")), List.of("node-2", "node-3"), fixedClock(now));
        verify(autodetectProcessManager, never()).vacateOpenJobsOnThisNode(anyInt(), any());

        tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-3", JobState.OPENED);
        addRelocatingJob(tasks, "job-3", null);
        addJob(tasks, "job-4", "node-4", JobState.OPENED);
        service.signalGracefulShutdown(withMlNode4(stateWithLocalNode(tasks, "node-2")), List.of("node-2", "node-3"), fixedClock(now));
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(1), any());
    }

    public void testFreeSlotsGivenTwoShuttingDownNodesShouldBeSplitByNodeRank() {
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        for (int i = 1; i <= 4; i++) {
            addJob(tasks, "job-2-" + i, "node-2", JobState.OPENED);
            addJob(tasks, "job-3-" + i, "node-3", JobState.OPENED);
        }
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        Clock clock = fixedClock(Instant.now());

        // node-4 is the only receiving node, with 3 slots.
        createService(3).signalGracefulShutdown(withMlNode4(stateWithLocalNode(tasks, "node-2")), List.of("node-3", "node-2"), clock);
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(2), any());

        createService(3).signalGracefulShutdown(withMlNode4(stateWithLocalNode(tasks, "node-3")), List.of("node-3", "node-2"), clock);
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(1), any());
    }

    public void testSingleFreeSlotGivenTwoShuttingDownNodesShouldOnlyLetFirstRankedNodeVacate() {
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        addJob(tasks, "job-3", "node-3", JobState.OPENED);
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);

        createService(1).signalGracefulShutdown(
            withMlNode4(stateWithLocalNode(tasks, "node-3")),
            List.of("node-2", "node-3"),
            fixedClock(Instant.now())
        );

        verify(autodetectProcessManager, never()).vacateOpenJobsOnThisNode(anyInt(), any());
    }

    public void testSingleFreeSlotGivenNodeMarkedEarlierShouldRankItFirst() {
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        addJob(tasks, "job-3", "node-3", JobState.OPENED);
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        long now = System.currentTimeMillis();
        NodesShutdownMetadata shutdowns = new NodesShutdownMetadata(
            Map.of("node-2", restartMarker("node-2", now), "node-3", restartMarker("node-3", now - 1000))
        );
        Clock clock = fixedClock(Instant.now());

        ClusterState localNode2 = ClusterState.builder(withMlNode4(stateWithLocalNode(tasks, "node-2")))
            .metadata(Metadata.builder(stateWithLocalNode(tasks, "node-2").metadata()).putCustom(NodesShutdownMetadata.TYPE, shutdowns))
            .build();
        createService(1).signalGracefulShutdown(localNode2, List.of("node-2", "node-3"), clock);
        verify(autodetectProcessManager, never()).vacateOpenJobsOnThisNode(anyInt(), any());

        ClusterState localNode3 = ClusterState.builder(withMlNode4(stateWithLocalNode(tasks, "node-3")))
            .metadata(Metadata.builder(stateWithLocalNode(tasks, "node-3").metadata()).putCustom(NodesShutdownMetadata.TYPE, shutdowns))
            .build();
        createService(1).signalGracefulShutdown(localNode3, List.of("node-2", "node-3"), clock);
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(1), any());
    }

    public void testAutoLimitGivenTwoReceivingNodesShouldVacateWhatTheyCanOpenAtOnce() {
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        for (int i = 1; i <= 8; i++) {
            addJob(tasks, "job-" + i, "node-2", JobState.OPENED);
        }
        addRelocatingJob(tasks, "job-9", null);
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);

        // node-3 and node-4 receive with 2 concurrent allocations each: 4 slots, 1 taken by job-9.
        createService(2).signalGracefulShutdown(withMlNode4(stateWithLocalNode2(tasks)), List.of("node-2"), fixedClock(Instant.now()));

        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(3), any());
    }

    public void testNoConcurrentJobAllocationsShouldStillVacateOneJobAtATime() {
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);

        createService(0).signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(Instant.now()));

        verify(autodetectProcessManager).vacateOpenJobsOnThisNode(eq(1), any());
    }

    public void testNoReceivingMlNodeShouldVacateAllJobsAndDatafeedsAtOnce() {
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        addJob(tasks, "job-3", "node-3", JobState.OPENED);

        // node-1 has no ml role, so no node can open the jobs and batching would only delay the shutdown.
        createService(2).signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2", "node-3"), fixedClock(Instant.now()));

        verify(datafeedRunner).vacateAllDatafeedsOnThisNode(REASON);
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode();
        verify(autodetectProcessManager, never()).vacateOpenJobsOnThisNode(anyInt(), any());
    }

    public void testAutoLimitOffShouldVacateAllJobsAndDatafeedsAtOnce() {
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-2", JobState.OPENED);

        createServiceWithoutLimit().signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(Instant.now()));

        verify(datafeedRunner).vacateAllDatafeedsOnThisNode(REASON);
        verify(autodetectProcessManager).vacateOpenJobsOnThisNode();
        verify(autodetectProcessManager, never()).vacateOpenJobsOnThisNode(anyInt(), any());
    }

    private static SingleNodeShutdownMetadata restartMarker(String nodeId, long startedAtMillis) {
        return SingleNodeShutdownMetadata.builder()
            .setNodeId(nodeId)
            .setNodeEphemeralId(nodeId)
            .setType(SingleNodeShutdownMetadata.Type.RESTART)
            .setStartedAtMillis(startedAtMillis)
            .setReason("test")
            .build();
    }

    public void testIsNodeSafeToShutdownGivenOnlyOtherShuttingDownNodeProgressesShouldNotTimeOut() {
        MlLifeCycleService service = createService(1);
        Instant start = Instant.now();
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-1", JobState.OPENED);
        addJob(tasks, "job-2", "node-3", JobState.OPENED);
        addJob(tasks, "job-3", "node-3", JobState.OPENED);
        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-1", "node-3"), fixedClock(start));

        Instant progress = start.plus(Duration.ofMinutes(9));
        tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-1", JobState.OPENED);
        addJob(tasks, "job-3", "node-3", JobState.OPENED);
        ClusterState state = stateWithLocalNode2(tasks);
        service.signalGracefulShutdown(state, List.of("node-1", "node-3"), fixedClock(progress));

        // node-1 made no progress of its own, but it waits for its share of the limit while node-3 drains.
        assertThat(service.getLastProgressTime("node-1"), is(progress));
        Clock afterStartTimeout = fixedClock(start.plus(MAX_GRACEFUL_SHUTDOWN_TIME).plusSeconds(1));
        assertThat(isNodeSafeToShutdown("node-1", state, service.getLastProgressTime("node-1"), afterStartTimeout), is(false));

        // A node marked later gets its own full timeout.
        Instant later = progress.plus(Duration.ofMinutes(5));
        service.signalGracefulShutdown(state, List.of("node-1", "node-3", "node-2"), fixedClock(later));
        assertThat(service.getLastProgressTime("node-2"), is(later));
    }

    private void assertVacatingJobOneFreesSlot(PersistentTasksCustomMetadata.Builder next, Duration elapsed) {
        MlLifeCycleService service = createService(1);
        when(autodetectProcessManager.vacateOpenJobsOnThisNode(anyInt(), any())).thenReturn(List.of("job-1"));
        when(autodetectProcessManager.numberOfJobsNotYetVacating()).thenReturn(1);
        PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
        addJob(tasks, "job-1", "node-2", JobState.OPENED);
        addJob(tasks, "job-2", "node-2", JobState.OPENED);
        Instant now = Instant.now();

        service.signalGracefulShutdown(stateWithLocalNode2(tasks), List.of("node-2"), fixedClock(now));
        verify(autodetectProcessManager, times(1)).vacateOpenJobsOnThisNode(eq(1), any());

        service.signalGracefulShutdown(stateWithLocalNode2(next), List.of("node-2"), fixedClock(now.plus(elapsed)));
        verify(autodetectProcessManager, times(2)).vacateOpenJobsOnThisNode(eq(1), any());
    }

    private void givenSettings(boolean useAutoVacatingJobsLimit, int concurrentJobAllocations) {
        Settings settings = Settings.builder()
            .put(MachineLearning.USE_AUTO_VACATING_JOBS_LIMIT.getKey(), useAutoVacatingJobsLimit)
            .put(MachineLearning.CONCURRENT_JOB_ALLOCATIONS.getKey(), concurrentJobAllocations)
            .build();
        when(clusterService.getSettings()).thenReturn(settings);
        when(clusterService.getClusterSettings()).thenReturn(
            new ClusterSettings(settings, Set.of(MachineLearning.USE_AUTO_VACATING_JOBS_LIMIT, MachineLearning.CONCURRENT_JOB_ALLOCATIONS))
        );
    }

    /**
     * Creates a service with the automatic vacating limit. In the test cluster only node-3 receives jobs while node-2 shuts
     * down, so the limit equals {@code concurrentJobAllocations}.
     */
    private MlLifeCycleService createService(int concurrentJobAllocations) {
        givenSettings(true, concurrentJobAllocations);
        return newService();
    }

    private MlLifeCycleService createServiceWithoutLimit() {
        givenSettings(false, MachineLearning.CONCURRENT_JOB_ALLOCATIONS.getDefault(Settings.EMPTY));
        return newService();
    }

    private MlLifeCycleService newService() {
        return new MlLifeCycleService(
            clusterService,
            threadPool,
            datafeedRunner,
            mlController,
            autodetectProcessManager,
            analyticsManager,
            memoryTracker
        );
    }

    /**
     * Adds a job task. A null node leaves the task unassigned. A null state means the
     * assigned node has not reported a state for this allocation yet, which reads as OPENING.
     */
    private static void addJob(PersistentTasksCustomMetadata.Builder tasks, String jobId, String nodeId, JobState state) {
        String taskId = MlTasks.jobTaskId(jobId);
        tasks.addTask(
            taskId,
            MlTasks.JOB_TASK_NAME,
            new OpenJobAction.JobParams(jobId),
            nodeId == null
                ? INITIAL_ASSIGNMENT
                : new PersistentTasksCustomMetadata.Assignment(
                    nodeId,
                    PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                    "test assignment"
                )
        );
        if (state != null) {
            tasks.updateTaskState(taskId, new JobTaskState(state, tasks.getLastAllocationId(), null, Instant.now()));
        }
    }

    /**
     * Adds a job task that was open on an earlier node: its state belongs to a previous allocation.
     */
    private static void addRelocatingJob(PersistentTasksCustomMetadata.Builder tasks, String jobId, String nodeId) {
        String taskId = MlTasks.jobTaskId(jobId);
        tasks.addTask(
            taskId,
            MlTasks.JOB_TASK_NAME,
            new OpenJobAction.JobParams(jobId),
            nodeId == null
                ? INITIAL_ASSIGNMENT
                : new PersistentTasksCustomMetadata.Assignment(
                    nodeId,
                    PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                    "test assignment"
                )
        );
        tasks.updateTaskState(taskId, new JobTaskState(JobState.OPENED, tasks.getLastAllocationId() - 1, null, Instant.now()));
    }

    private static ClusterState stateWithLocalNode2(PersistentTasksCustomMetadata.Builder tasks) {
        return stateWithLocalNode(tasks, "node-2");
    }

    /**
     * node-1 is the master and has no ml role. node-2 and node-3 are ML nodes.
     */
    private static ClusterState stateWithLocalNode(PersistentTasksCustomMetadata.Builder tasks, String localNodeId) {
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        for (int i = 1; i <= 3; i++) {
            Set<DiscoveryNodeRole> roles = i == 1
                ? DiscoveryNodeRole.roles().stream().filter(role -> role != DiscoveryNodeRole.ML_ROLE).collect(Collectors.toSet())
                : DiscoveryNodeRole.roles();
            nodes.add(testNode(i, roles));
        }
        nodes.masterNodeId("node-1").localNodeId(localNodeId);
        Metadata metadata = Metadata.builder().putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build()).build();
        return ClusterState.builder(ClusterState.EMPTY_STATE).nodes(nodes).metadata(metadata).build();
    }

    private static ClusterState withMlNode4(ClusterState state) {
        return ClusterState.builder(state).nodes(DiscoveryNodes.builder(state.nodes()).add(testNode(4, DiscoveryNodeRole.roles()))).build();
    }

    private static DiscoveryNode testNode(int i, Set<DiscoveryNodeRole> roles) {
        return DiscoveryNodeUtils.create(
            "node-" + i + "-name",
            "node-" + i,
            new TransportAddress(InetAddress.getLoopbackAddress(), 9299 + i),
            Collections.emptyMap(),
            roles
        );
    }

    private static ClusterState withShutdownMarkers(ClusterState state, String... nodeIds) {
        Map<String, SingleNodeShutdownMetadata> markers = new HashMap<>();
        for (String nodeId : nodeIds) {
            markers.put(nodeId, restartMarker(nodeId, System.currentTimeMillis()));
        }
        return ClusterState.builder(state)
            .metadata(Metadata.builder(state.metadata()).putCustom(NodesShutdownMetadata.TYPE, new NodesShutdownMetadata(markers)))
            .build();
    }

    private static Clock fixedClock(Instant instant) {
        return Clock.fixed(instant, ZoneId.systemDefault());
    }
}
