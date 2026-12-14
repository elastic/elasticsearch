/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.autoscaling;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.core.ml.MlConfigVersion;
import org.elasticsearch.xpack.core.ml.MlTasks;
import org.elasticsearch.xpack.core.ml.action.OpenJobAction;
import org.elasticsearch.xpack.core.ml.action.StartDataFrameAnalyticsAction;
import org.elasticsearch.xpack.core.ml.action.StartTrainedModelDeploymentAction;
import org.elasticsearch.xpack.core.ml.autoscaling.MlAutoscalingStats;
import org.elasticsearch.xpack.core.ml.inference.assignment.Priority;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingInfo;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingState;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignment;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignmentMetadata;
import org.elasticsearch.xpack.core.ml.job.config.JobState;
import org.elasticsearch.xpack.core.ml.job.config.JobTaskState;
import org.elasticsearch.xpack.core.ml.job.config.JobTests;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.job.NodeLoad;
import org.elasticsearch.xpack.ml.job.NodeLoadDetector;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.core.ml.MachineLearningField.USE_AUTO_MACHINE_MEMORY_PERCENT;
import static org.elasticsearch.xpack.ml.MachineLearning.MAX_MACHINE_MEMORY_PERCENT;
import static org.elasticsearch.xpack.ml.MachineLearning.MAX_OPEN_JOBS_PER_NODE;
import static org.elasticsearch.xpack.ml.job.JobNodeSelector.AWAITING_LAZY_ASSIGNMENT;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Observation of stranded lazy jobs through the production entry, with real tasks and node attributes.
 * Whatever the probe finds, the stats must equal the legacy stats.
 */
public class MlAutoscalingStrandedJobObservationTests extends ESTestCase {

    private static final String LOGGER = FragmentationAwareScaling.class.getCanonicalName();
    private static final String MARKER = "[ml_autoscaling_fragmentation]";

    private final Map<String, Long> jobMemory = new HashMap<>();
    private final PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
    private final TrainedModelAssignmentMetadata.Builder trainedModels = TrainedModelAssignmentMetadata.Builder.empty();
    private NodesShutdownMetadata shutdowns = NodesShutdownMetadata.EMPTY;
    private Settings clusterSettingValues = Settings.EMPTY;
    private int nodeCount = 2;
    private String machineMemoryAttr = String.valueOf(2L * 1024 * 1024 * 1024);

    private DiscoveryNodes nodes() {
        DiscoveryNodes.Builder builder = DiscoveryNodes.builder();
        for (int i = 0; i < nodeCount; i++) {
            builder.add(
                DiscoveryNodeUtils.builder("node-" + i)
                    .name("node-" + i)
                    .attributes(
                        Map.of(
                            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
                            machineMemoryAttr,
                            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
                            "100000000",
                            MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR,
                            "4",
                            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
                            MlConfigVersion.CURRENT.toString()
                        )
                    )
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build()
            );
        }
        return builder.build();
    }

    private ClusterSettings clusterSettings() {
        return new ClusterSettings(
            clusterSettingValues,
            Set.of(
                MachineLearning.ALLOCATED_PROCESSORS_SCALE,
                MAX_OPEN_JOBS_PER_NODE,
                MAX_MACHINE_MEMORY_PERCENT,
                USE_AUTO_MACHINE_MEMORY_PERCENT
            )
        );
    }

    private MlMemoryTracker memoryTracker() {
        MlMemoryTracker tracker = mock(MlMemoryTracker.class);
        when(tracker.isRecentlyRefreshed()).thenReturn(true);
        when(tracker.getAnomalyDetectorJobMemoryRequirement(anyString())).thenAnswer(i -> jobMemory.get(i.<String>getArgument(0)));
        when(tracker.getDataFrameAnalyticsJobMemoryRequirement(anyString())).thenAnswer(i -> jobMemory.get(i.<String>getArgument(0)));
        when(tracker.getJobMemoryRequirement(anyString(), anyString())).thenAnswer(i -> jobMemory.get(i.<String>getArgument(1)));
        return tracker;
    }

    /** The memory an empty node offers to ML jobs, as the allocator sees it. */
    private long nodeMlMemory() {
        DiscoveryNodes nodes = nodes();
        ClusterState state = ClusterState.builder(new ClusterName("test")).nodes(nodes).build();
        NodeLoad load = new NodeLoadDetector(memoryTracker()).detectNodeLoad(state, nodes.get("node-0"), 512, 30, false);
        assertThat("the node must have usable ML memory", load.getMaxMlMemory() > 0, equalTo(true));
        return load.getMaxMlMemory();
    }

    private void runningAnomalyDetectionJob(String id, String nodeId, long memory) {
        jobMemory.put(id, memory);
        tasks.addTask(MlTasks.jobTaskId(id), MlTasks.JOB_TASK_NAME, new OpenJobAction.JobParams(id), assignment(nodeId));
        tasks.updateTaskState(MlTasks.jobTaskId(id), new JobTaskState(JobState.OPENED, 1, null, null));
    }

    private void runningDataFrameAnalyticsJob(String id, String nodeId, long memory) {
        jobMemory.put(id, memory);
        tasks.addTask(
            MlTasks.dataFrameAnalyticsTaskId(id),
            MlTasks.DATA_FRAME_ANALYTICS_TASK_NAME,
            new StartDataFrameAnalyticsAction.TaskParams(id, MlConfigVersion.CURRENT, true),
            assignment(nodeId)
        );
    }

    private void waitingAnomalyDetectionJob(String id, long memory) {
        jobMemory.put(id, memory);
        OpenJobAction.JobParams params = new OpenJobAction.JobParams(id);
        params.setJob(JobTests.buildJobBuilder(id).build());
        tasks.addTask(MlTasks.jobTaskId(id), MlTasks.JOB_TASK_NAME, params, AWAITING_LAZY_ASSIGNMENT);
    }

    private void waitingDataFrameAnalyticsJob(String id, long memory) {
        jobMemory.put(id, memory);
        tasks.addTask(
            MlTasks.dataFrameAnalyticsTaskId(id),
            MlTasks.DATA_FRAME_ANALYTICS_TASK_NAME,
            new StartDataFrameAnalyticsAction.TaskParams(id, MlConfigVersion.CURRENT, true),
            AWAITING_LAZY_ASSIGNMENT
        );
    }

    private static PersistentTasksCustomMetadata.Assignment assignment(String nodeId) {
        return new PersistentTasksCustomMetadata.Assignment(nodeId, "test");
    }

    private void inferenceDeploymentOnEveryNode(long estimatedMemory) {
        // The memory estimate is the per-deployment memory plus the model size, with no per-allocation part.
        var params = new StartTrainedModelDeploymentAction.TaskParams(
            "model",
            "deployment",
            1L,
            1,
            1,
            1024,
            null,
            Priority.NORMAL,
            estimatedMemory - 1,
            0L
        );
        assertThat(params.estimateMemoryUsageBytes(), equalTo(estimatedMemory));
        var assignment = TrainedModelAssignment.Builder.empty(params, null);
        for (int i = 0; i < nodeCount; i++) {
            assignment.addRoutingEntry("node-" + i, new RoutingInfo(1, 1, RoutingState.STARTED, ""));
        }
        trainedModels.addNewAssignment("deployment", assignment);
    }

    private void shutDown(String nodeId) {
        SingleNodeShutdownMetadata shutdown = SingleNodeShutdownMetadata.builder()
            .setNodeId(nodeId)
            .setNodeEphemeralId(nodeId)
            .setType(SingleNodeShutdownMetadata.Type.REMOVE)
            .setReason("test")
            .setStartedAtMillis(0L)
            .build();
        shutdowns = new NodesShutdownMetadata(Map.of(nodeId, shutdown));
    }

    private MlAutoscalingStats stats(FragmentationAwareScaling scaling, MlMemoryTracker tracker) {
        ClusterState state = ClusterState.builder(new ClusterName("test"))
            .nodes(nodes())
            .metadata(
                Metadata.builder()
                    .putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build())
                    .putCustom(NodesShutdownMetadata.TYPE, shutdowns)
                    .putCustom(TrainedModelAssignmentMetadata.NAME, trainedModels.build())
            )
            .build();
        PlainActionFuture<MlAutoscalingStats> future = new PlainActionFuture<>();
        MlAutoscalingResourceTracker.getMlAutoscalingStats(state, clusterSettings(), tracker, Settings.EMPTY, scaling, future);
        return future.actionGet();
    }

    /** Runs the poll with the observation on and off. Returns the stats after checking that both are equal. */
    private MlAutoscalingStats assertObservationLeavesStatsUnchanged(String expectedLog) {
        MlMemoryTracker tracker = memoryTracker();
        MlAutoscalingStats legacy = stats(FragmentationAwareScaling.NOOP, tracker);
        FragmentationAwareScaling observing = new FragmentationAwareScaling(true, () -> 0L);
        try (MockLog mockLog = MockLog.capture(FragmentationAwareScaling.class)) {
            mockLog.addExpectation(
                expectedLog == null
                    ? new MockLog.UnseenEventExpectation("no divergence", LOGGER, Level.INFO, MARKER + "*")
                    : new MockLog.SeenEventExpectation("divergence", LOGGER, Level.INFO, MARKER + " * " + expectedLog + "*")
            );
            MlAutoscalingStats observed = stats(observing, tracker);
            assertThat(observed, equalTo(legacy));
            mockLog.assertAllExpectationsMatched();
        }
        return legacy;
    }

    public void testStrandedAnomalyDetectionJobShouldBeObservedAsOneExtraNode() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);

        assertObservationLeavesStatsUnchanged(
            "It would set minimum [3] nodes and no node removal. Legacy autoscaling sets minimum [1] nodes"
        );
    }

    public void testStrandedDataFrameAnalyticsJobShouldBeObservedAsOneExtraNode() {
        long mem = nodeMlMemory();
        runningDataFrameAnalyticsJob("running-0", "node-0", mem * 6 / 10);
        runningDataFrameAnalyticsJob("running-1", "node-1", mem * 6 / 10);
        waitingDataFrameAnalyticsJob("waiting", mem * 6 / 10);

        assertObservationLeavesStatsUnchanged("It would set minimum [3] nodes");
    }

    public void testStrandedJobAmongFittingJobsShouldBeObservedAsOneExtraNode() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting-0", mem * 45 / 100);
        waitingDataFrameAnalyticsJob("waiting-1", mem / 20);

        assertObservationLeavesStatsUnchanged("It would set minimum [3] nodes");
    }

    public void testJobThatFitsOnALiveNodeShouldNotBeObserved() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem / 10);

        assertObservationLeavesStatsUnchanged(null);
    }

    public void testOpeningBurstShouldNotBeObserved() {
        // Both nodes are empty. The job waits only because of the transient opening throttle.
        waitingAnomalyDetectionJob("waiting", nodeMlMemory() / 2);

        assertObservationLeavesStatsUnchanged(null);
    }

    public void testSlotLimitShouldStrandAJobThatFitsByMemory() {
        clusterSettingValues = Settings.builder().put(MAX_OPEN_JOBS_PER_NODE.getKey(), 1).build();
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem / 10);
        waitingAnomalyDetectionJob("waiting", mem / 10);

        assertObservationLeavesStatsUnchanged("It would set minimum [3] nodes");
    }

    public void testInferenceDeploymentOnEveryNodeShouldNotHideAStrandedJob() {
        machineMemoryAttr = String.valueOf(8L * 1024 * 1024 * 1024);
        long mem = nodeMlMemory();
        // The allocator charges the deployment on both nodes, legacy autoscaling counts it once.
        inferenceDeploymentOnEveryNode(mem * 7 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 65 / 100);

        assertObservationLeavesStatsUnchanged("It would set minimum [3] nodes");
    }

    public void testFullTierShouldNotBeObserved() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 8 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 8 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);

        assertObservationLeavesStatsUnchanged(null);
    }

    public void testOversizedJobShouldNotBeObserved() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem / 10);
        waitingAnomalyDetectionJob("waiting", mem * 2);

        assertObservationLeavesStatsUnchanged(null);
    }

    public void testShuttingDownNodeShouldNotCountAsRoom() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        shutDown("node-1");
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);

        assertObservationLeavesStatsUnchanged("It would set minimum [2] nodes");
    }

    public void testUnknownNodeMemoryShouldNotBeObserved() {
        long mem = nodeMlMemory();
        machineMemoryAttr = "-1";
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);

        assertObservationLeavesStatsUnchanged(null);
    }

    public void testFailingProbeShouldNotChangeTheStats() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);
        MlMemoryTracker failing = memoryTracker();
        when(failing.getJobMemoryRequirement(anyString(), anyString())).thenThrow(new IllegalStateException("test"));

        MlAutoscalingStats legacy = stats(FragmentationAwareScaling.NOOP, failing);
        try (MockLog mockLog = MockLog.capture(FragmentationAwareScaling.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation("failure", LOGGER, Level.WARN, MARKER + " Fragmentation-aware autoscaling failed*")
            );
            assertThat(stats(new FragmentationAwareScaling(true, () -> 0L), failing), equalTo(legacy));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testDisabledFlagShouldNotRunTheProbe() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);
        MlMemoryTracker tracker = memoryTracker();
        try (MockLog mockLog = MockLog.capture(FragmentationAwareScaling.class)) {
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("silent", LOGGER, Level.INFO, MARKER + "*"));
            assertThat(stats(new FragmentationAwareScaling(false, () -> 0L), tracker).wantedMinNodes(), equalTo(1));
            mockLog.assertAllExpectationsMatched();
        }
    }
}
