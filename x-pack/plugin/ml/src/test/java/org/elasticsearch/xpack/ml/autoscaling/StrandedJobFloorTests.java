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
import org.elasticsearch.common.unit.ByteSizeValue;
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
import org.elasticsearch.xpack.core.ml.job.config.Job;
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

import static org.elasticsearch.persistent.PersistentTasksCustomMetadata.INITIAL_ASSIGNMENT;
import static org.elasticsearch.xpack.core.ml.MachineLearningField.USE_AUTO_MACHINE_MEMORY_PERCENT;
import static org.elasticsearch.xpack.ml.MachineLearning.MAX_MACHINE_MEMORY_PERCENT;
import static org.elasticsearch.xpack.ml.MachineLearning.MAX_OPEN_JOBS_PER_NODE;
import static org.elasticsearch.xpack.ml.job.JobNodeSelector.AWAITING_LAZY_ASSIGNMENT;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The stranded job floor on top of the legacy stats, with real tasks and node attributes.
 * Without the flag the result equals the legacy stats. With the flag only {@code wantedMinNodes} differs.
 */
public class StrandedJobFloorTests extends ESTestCase {

    private static final String LOGGER = StrandedJobFloorLog.class.getCanonicalName();
    private static final String MARKER = "[ml_autoscaling_fragmentation]";

    private final Map<String, Long> jobMemory = new HashMap<>();
    private final PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
    private final TrainedModelAssignmentMetadata.Builder trainedModels = TrainedModelAssignmentMetadata.Builder.empty();
    private NodesShutdownMetadata shutdowns = NodesShutdownMetadata.EMPTY;
    private Settings clusterSettingValues = Settings.EMPTY;
    private int nodeCount = 2;
    private String machineMemoryAttr = String.valueOf(ByteSizeValue.ofGb(2).getBytes());
    private final Map<String, String> machineMemoryAttrByNode = new HashMap<>();

    private DiscoveryNodes nodes() {
        DiscoveryNodes.Builder builder = DiscoveryNodes.builder();
        for (int i = 0; i < nodeCount; i++) {
            builder.add(
                DiscoveryNodeUtils.builder("node-" + i)
                    .name("node-" + i)
                    .attributes(
                        Map.of(
                            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
                            machineMemoryAttrByNode.getOrDefault("node-" + i, machineMemoryAttr),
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
        waitingAnomalyDetectionJob(JobTests.buildJobBuilder(id).build(), memory);
    }

    private void waitingAnomalyDetectionJob(Job job, long memory) {
        String id = job.getId();
        jobMemory.put(id, memory);
        OpenJobAction.JobParams params = new OpenJobAction.JobParams(id);
        params.setJob(job);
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
        return nodeId == null
            ? INITIAL_ASSIGNMENT
            : new PersistentTasksCustomMetadata.Assignment(nodeId, PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED, "test");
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

    private ClusterState state() {
        return ClusterState.builder(new ClusterName("test"))
            .nodes(nodes())
            .metadata(
                Metadata.builder()
                    .putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build())
                    .putCustom(NodesShutdownMetadata.TYPE, shutdowns)
                    .putCustom(TrainedModelAssignmentMetadata.NAME, trainedModels.build())
            )
            .build();
    }

    private MlAutoscalingStats legacyStats(MlMemoryTracker tracker) {
        PlainActionFuture<MlAutoscalingStats> future = new PlainActionFuture<>();
        MlAutoscalingResourceTracker.getMlAutoscalingStats(state(), clusterSettings(), tracker, Settings.EMPTY, future);
        return future.actionGet();
    }

    private static MlAutoscalingStats withMinNodes(MlAutoscalingStats stats, int minNodes) {
        return new MlAutoscalingStats(
            stats.currentTotalNodes(),
            stats.currentPerNodeMemoryBytes(),
            stats.currentTotalModelMemoryBytes(),
            stats.currentTotalProcessorsInUse(),
            minNodes,
            stats.wantedExtraPerNodeMemoryBytes(),
            stats.wantedExtraPerNodeNodeProcessors(),
            stats.wantedExtraModelMemoryBytes(),
            stats.wantedExtraProcessors(),
            stats.unwantedNodeMemoryBytesToRemove(),
            stats.currentPerNodeMemoryOverheadBytes()
        );
    }

    /**
     * Checks both modes. Without the flag the stats equal the legacy stats and the floor is logged.
     * With the flag the stats equal the legacy stats, except for the minimum node count.
     *
     * @param expectedMinNodes the minimum node count with the floor, or null if the floor must change nothing
     */
    private void assertFloor(Integer expectedMinNodes) {
        MlMemoryTracker tracker = memoryTracker();
        MlAutoscalingStats legacy = legacyStats(tracker);
        try (MockLog mockLog = MockLog.capture(StrandedJobFloorLog.class)) {
            mockLog.addExpectation(
                expectedMinNodes == null
                    ? new MockLog.UnseenEventExpectation("no difference", LOGGER, Level.INFO, MARKER + "*")
                    : new MockLog.SeenEventExpectation(
                        "difference",
                        LOGGER,
                        Level.INFO,
                        MARKER
                            + " * The minimum is ["
                            + expectedMinNodes
                            + "] nodes with the floor and ["
                            + legacy.wantedMinNodes()
                            + "] nodes without it. The floor is not applied.*"
                    )
            );
            var shadow = new StrandedJobFloor(false).apply(legacy, state(), clusterSettings(), tracker);
            assertThat(shadow, equalTo(legacy));
            mockLog.assertAllExpectationsMatched();
        }
        var active = new StrandedJobFloor(true).apply(legacy, state(), clusterSettings(), tracker);
        assertThat(active, equalTo(expectedMinNodes == null ? legacy : withMinNodes(legacy, expectedMinNodes)));
    }

    public void testStrandedAnomalyDetectionJobShouldHaveAFloorAsOneExtraNode() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);

        assertFloor(3);
    }

    public void testJobThatNoActiveNodeAcceptsShouldHaveNoFloor() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        // A new node of the same kind would reject the job as well, so adding one does not help.
        Job needsNewerNode = JobTests.buildJobBuilder("waiting")
            .setModelSnapshotId("snapshot")
            .setModelSnapshotMinVersion(MlConfigVersion.fromId(MlConfigVersion.CURRENT.id() + 1000))
            .build();
        waitingAnomalyDetectionJob(needsNewerNode, mem * 6 / 10);

        assertFloor(null);
    }

    public void testStrandedDataFrameAnalyticsJobShouldHaveAFloorAsOneExtraNode() {
        long mem = nodeMlMemory();
        runningDataFrameAnalyticsJob("running-0", "node-0", mem * 6 / 10);
        runningDataFrameAnalyticsJob("running-1", "node-1", mem * 6 / 10);
        waitingDataFrameAnalyticsJob("waiting", mem * 6 / 10);

        assertFloor(3);
    }

    public void testStrandedJobAmongFittingJobsShouldHaveAFloorAsOneExtraNode() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting-0", mem * 45 / 100);
        waitingDataFrameAnalyticsJob("waiting-1", mem / 20);

        assertFloor(3);
    }

    public void testJobThatFitsOnALiveNodeShouldHaveNoFloor() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem / 10);

        assertFloor(null);
    }

    public void testOpeningBurstShouldHaveNoFloor() {
        // Both nodes are empty. The job waits only because of the transient opening throttle.
        waitingAnomalyDetectionJob("waiting", nodeMlMemory() / 2);

        assertFloor(null);
    }

    public void testSlotLimitShouldStrandAJobThatFitsByMemory() {
        clusterSettingValues = Settings.builder().put(MAX_OPEN_JOBS_PER_NODE.getKey(), 1).build();
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem / 10);
        waitingAnomalyDetectionJob("waiting", mem / 10);

        assertFloor(3);
    }

    public void testInferenceDeploymentOnEveryNodeShouldNotHideAStrandedJob() {
        machineMemoryAttr = String.valueOf(ByteSizeValue.ofGb(8).getBytes());
        long mem = nodeMlMemory();
        // The allocator charges the deployment on both nodes, legacy autoscaling counts it once.
        inferenceDeploymentOnEveryNode(mem * 7 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 65 / 100);

        assertFloor(3);
    }

    public void testFullTierShouldHaveNoFloor() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 8 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 8 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);

        assertFloor(null);
    }

    public void testOversizedJobShouldHaveNoFloor() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem / 10);
        waitingAnomalyDetectionJob("waiting", mem * 2);

        assertFloor(null);
    }

    public void testShuttingDownNodeShouldNotCountAsRoom() {
        nodeCount = 3;
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        shutDown("node-2");
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);

        assertFloor(3);
    }

    public void testUnknownNodeMemoryShouldHaveNoFloor() {
        long mem = nodeMlMemory();
        machineMemoryAttr = "-1";
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);

        assertFloor(null);
    }

    public void testMixedNodeSizesShouldHaveNoFloor() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);
        machineMemoryAttrByNode.put("node-1", String.valueOf(ByteSizeValue.ofGb(4).getBytes()));

        assertFloor(null);
    }

    public void testJobWithoutKnownMemoryShouldHaveNoFloor() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);
        jobMemory.remove("waiting");

        assertFloor(null);
    }

    public void testFailingFloorShouldReturnTheLegacyStats() {
        long mem = nodeMlMemory();
        runningAnomalyDetectionJob("running-0", "node-0", mem * 6 / 10);
        runningAnomalyDetectionJob("running-1", "node-1", mem * 6 / 10);
        waitingAnomalyDetectionJob("waiting", mem * 6 / 10);
        MlMemoryTracker failing = memoryTracker();
        MlAutoscalingStats legacy = legacyStats(failing);
        when(failing.getJobMemoryRequirement(anyString(), anyString())).thenThrow(new IllegalStateException("test"));

        try (MockLog mockLog = MockLog.capture(StrandedJobFloorLog.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation("failure", LOGGER, Level.WARN, MARKER + " The stranded job floor failed*")
            );
            assertThat(new StrandedJobFloor(true).apply(legacy, state(), clusterSettings(), failing), equalTo(legacy));
            mockLog.assertAllExpectationsMatched();
        }
    }
}
