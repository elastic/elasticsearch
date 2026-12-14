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
 * Fragmentation-aware scaling through the production entry, with real tasks and node attributes.
 * With the flag on, only the two scaling signals may differ from the legacy stats.
 */
public class MlAutoscalingFragmentationTests extends ESTestCase {

    private static final String LOGGER = FragmentationAwareScaling.class.getCanonicalName();
    private static final String MARKER = "[ml_autoscaling_fragmentation]";

    private final Map<String, Long> jobMemory = new HashMap<>();
    private final PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
    private final TrainedModelAssignmentMetadata.Builder inference = TrainedModelAssignmentMetadata.Builder.empty();
    private NodesShutdownMetadata shutdowns = NodesShutdownMetadata.EMPTY;
    private Settings clusterSettingValues = Settings.EMPTY;
    private Settings settings = Settings.EMPTY;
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

    private static OpenJobAction.JobParams jobParams(String id) {
        OpenJobAction.JobParams params = new OpenJobAction.JobParams(id);
        params.setJob(JobTests.buildJobBuilder(id).build());
        return params;
    }

    private void runningAnomalyDetectionJob(String id, String nodeId, long memory) {
        jobMemory.put(id, memory);
        tasks.addTask(MlTasks.jobTaskId(id), MlTasks.JOB_TASK_NAME, jobParams(id), assignment(nodeId));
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
        tasks.addTask(MlTasks.jobTaskId(id), MlTasks.JOB_TASK_NAME, jobParams(id), AWAITING_LAZY_ASSIGNMENT);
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
                    .putCustom(TrainedModelAssignmentMetadata.NAME, inference.build())
            )
            .build();
        PlainActionFuture<MlAutoscalingStats> future = new PlainActionFuture<>();
        MlAutoscalingResourceTracker.getMlAutoscalingStats(state, clusterSettings(), tracker, settings, scaling, future);
        return future.actionGet();
    }

    private void inferenceRoute(String nodeId, Priority priority, RoutingState state, int targetAllocations) {
        String id = "model-" + nodeId + "-" + priority + "-" + state;
        long modelBytes = ByteSizeValue.ofMb(10).getBytes();
        var params = new StartTrainedModelDeploymentAction.TaskParams(
            id,
            id,
            modelBytes,
            1,
            1,
            1024,
            ByteSizeValue.ofBytes(modelBytes),
            priority,
            0L,
            0L
        );
        inference.addNewAssignment(
            id,
            TrainedModelAssignment.Builder.empty(params, null)
                .addRoutingEntry(nodeId, new RoutingInfo(targetAllocations, targetAllocations, state, ""))
        );
    }

    private static MlAutoscalingStats withSignals(MlAutoscalingStats base, int wantedMinNodes, long unwantedNodeMemoryBytesToRemove) {
        return new MlAutoscalingStats(
            base.currentTotalNodes(),
            base.currentPerNodeMemoryBytes(),
            base.currentTotalModelMemoryBytes(),
            base.currentTotalProcessorsInUse(),
            wantedMinNodes,
            base.wantedExtraPerNodeMemoryBytes(),
            base.wantedExtraPerNodeNodeProcessors(),
            base.wantedExtraModelMemoryBytes(),
            base.wantedExtraProcessors(),
            unwantedNodeMemoryBytesToRemove,
            base.currentPerNodeMemoryOverheadBytes()
        );
    }

    private MlAutoscalingStats legacyStats() {
        return stats(FragmentationAwareScaling.NOOP, memoryTracker());
    }

    private MlAutoscalingStats awareStats(String expectedLog) {
        FragmentationAwareScaling scaling = new FragmentationAwareScaling(true, () -> 0L);
        try (MockLog mockLog = MockLog.capture(FragmentationAwareScaling.class)) {
            mockLog.addExpectation(
                expectedLog == null
                    ? new MockLog.UnseenEventExpectation("no divergence", LOGGER, Level.INFO, MARKER + "*")
                    : new MockLog.SeenEventExpectation("divergence", LOGGER, Level.INFO, MARKER + " *" + expectedLog + "*")
            );
            MlAutoscalingStats aware = stats(scaling, memoryTracker());
            mockLog.assertAllExpectationsMatched();
            return aware;
        }
    }

    /** Checks that the flag off gives the legacy stats and that the flag on changes only the two scaling signals. */
    private void assertSignals(int wantedMinNodes, boolean removal, String expectedLog) {
        MlAutoscalingStats legacy = legacyStats();
        assertThat(stats(new FragmentationAwareScaling(false, () -> 0L), memoryTracker()), equalTo(legacy));
        long removeBytes = removal ? legacy.currentPerNodeMemoryBytes() : 0L;
        assertThat(awareStats(expectedLog), equalTo(withSignals(legacy, wantedMinNodes, removeBytes)));
    }

    private void assertLegacyWouldRemoveANode() {
        assertThat(
            "legacy must approve the removal for this case to matter",
            legacyStats().unwantedNodeMemoryBytesToRemove() > 0,
            equalTo(true)
        );
    }

    private long unitOfFreeMemory() {
        return (nodeMlMemory() - MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes()) / 100;
    }

    public void testStrandedAnomalyDetectionJobShouldGetOneExtraNode() {
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("running-0", "node-0", 60 * u);
        runningAnomalyDetectionJob("running-1", "node-1", 60 * u);
        waitingAnomalyDetectionJob("waiting", 60 * u);

        assertSignals(3, false, "ML autoscaling requests [3] nodes and no node removal. Legacy autoscaling would request [1] nodes");
    }

    public void testStrandedDataFrameAnalyticsJobShouldGetOneExtraNode() {
        long u = unitOfFreeMemory();
        runningDataFrameAnalyticsJob("running-0", "node-0", 60 * u);
        runningDataFrameAnalyticsJob("running-1", "node-1", 60 * u);
        waitingDataFrameAnalyticsJob("waiting", 60 * u);

        assertSignals(3, false, "ML autoscaling requests [3] nodes");
    }

    public void testSeveralStrandedJobsShouldGetOneExtraNode() {
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("running-0", "node-0", 60 * u);
        runningAnomalyDetectionJob("running-1", "node-1", 60 * u);
        waitingAnomalyDetectionJob("waiting-0", 60 * u);
        waitingDataFrameAnalyticsJob("waiting-1", 60 * u);
        waitingAnomalyDetectionJob("waiting-2", 60 * u);

        assertSignals(3, false, "ML autoscaling requests [3] nodes");
    }

    public void testJobThatFitsOnALiveNodeShouldGetNoExtraNode() {
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("running-0", "node-0", 60 * u);
        runningAnomalyDetectionJob("running-1", "node-1", 60 * u);
        waitingAnomalyDetectionJob("waiting", 10 * u);

        assertSignals(1, false, null);
    }

    public void testOpeningBurstShouldGetNoExtraNode() {
        // Both nodes are empty. The job waits only because of the transient opening throttle.
        waitingAnomalyDetectionJob("waiting", 40 * unitOfFreeMemory());

        assertSignals(1, false, null);
    }

    public void testSlotLimitShouldStrandAJobThatFitsByMemory() {
        clusterSettingValues = Settings.builder().put(MAX_OPEN_JOBS_PER_NODE.getKey(), 1).build();
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("running-0", "node-0", 10 * u);
        runningAnomalyDetectionJob("running-1", "node-1", 10 * u);
        waitingAnomalyDetectionJob("waiting", 10 * u);

        assertSignals(3, false, "ML autoscaling requests [3] nodes");
    }

    public void testOversizedJobShouldGetNoExtraNode() {
        runningAnomalyDetectionJob("running-0", "node-0", 10 * unitOfFreeMemory());
        waitingAnomalyDetectionJob("waiting", 200 * unitOfFreeMemory());

        assertSignals(1, false, null);
    }

    public void testShuttingDownNodeShouldNotCountAsRoom() {
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("running-0", "node-0", 60 * u);
        shutDown("node-1");
        waitingAnomalyDetectionJob("waiting", 60 * u);

        assertSignals(2, false, "ML autoscaling requests [2] nodes");
    }

    public void testUnknownNodeMemoryShouldGetNoExtraNode() {
        long u = unitOfFreeMemory();
        machineMemoryAttr = "-1";
        runningAnomalyDetectionJob("running-0", "node-0", 60 * u);
        runningAnomalyDetectionJob("running-1", "node-1", 60 * u);
        waitingAnomalyDetectionJob("waiting", 60 * u);

        assertSignals(1, false, null);
    }

    public void testFailingProbeShouldKeepTheLegacyFloorAndRemoveNoJobBearingNode() {
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("running-0", "node-0", 60 * u);
        runningAnomalyDetectionJob("running-1", "node-1", 60 * u);
        waitingAnomalyDetectionJob("waiting", 60 * u);
        MlMemoryTracker failing = memoryTracker();
        when(failing.getJobMemoryRequirement(anyString(), anyString())).thenThrow(new IllegalStateException("test"));

        MlAutoscalingStats legacy = stats(FragmentationAwareScaling.NOOP, failing);
        try (MockLog mockLog = MockLog.capture(FragmentationAwareScaling.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation("failure", LOGGER, Level.WARN, MARKER + " Fragmentation-aware autoscaling failed*")
            );
            assertThat(stats(new FragmentationAwareScaling(true, () -> 0L), failing), equalTo(withSignals(legacy, 1, 0L)));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testRemovalShouldBeDeniedWhenNoNodeCanTakeTheWholeBatchOfAVictim() {
        // Legacy splits the jobs of the first node over the other two. Their order is not under our control.
        nodeCount = 3;
        long unit = unitOfFreeMemory() * 10;
        runningAnomalyDetectionJob("a-0", "node-0", unit);
        runningAnomalyDetectionJob("a-1", "node-0", 2 * unit);
        runningAnomalyDetectionJob("a-2", "node-0", 5 * unit);
        runningAnomalyDetectionJob("b", "node-1", 4 * unit);
        runningAnomalyDetectionJob("c", "node-2", 5 * unit);

        assertLegacyWouldRemoveANode();
        assertSignals(1, false, "no common survivor");
    }

    public void testRemovalShouldBeDeniedForAMixedVictimEvenWhenItsJobsFitElsewhere() {
        nodeCount = 3;
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("a", "node-0", 20 * u);
        runningAnomalyDetectionJob("b", "node-1", 60 * u);
        runningAnomalyDetectionJob("c", "node-2", 55 * u);
        inferenceRoute("node-2", randomFrom(Priority.NORMAL, Priority.LOW), RoutingState.STARTED, 1);

        assertLegacyWouldRemoveANode();
        assertSignals(1, false, "mixed victim");
    }

    public void testRemovalShouldBeAllowedWhenTheBatchFitsTheCommonSurvivorExactly() {
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("a", "node-0", 50 * u);
        runningAnomalyDetectionJob("b", "node-1", 50 * u);

        assertSignals(1, true, null);
    }

    public void testRemovalShouldBeDeniedWhenTheDummyEntityTakesTheLastRoomOfTheSurvivor() {
        long u = unitOfFreeMemory();
        settings = Settings.builder().put(MachineLearning.DUMMY_ENTITY_MEMORY.getKey(), ByteSizeValue.ofBytes(3 * u)).build();
        runningAnomalyDetectionJob("a", "node-0", 50 * u);
        runningAnomalyDetectionJob("b", "node-1", 50 * u);

        assertLegacyWouldRemoveANode();
        assertSignals(1, false, "no common survivor");
    }

    public void testRemovalShouldBeDeniedWhenNoSlotIsLeftOnTheSurvivor() {
        clusterSettingValues = Settings.builder().put(MAX_OPEN_JOBS_PER_NODE.getKey(), 1).build();
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("a", "node-0", 10 * u);
        runningAnomalyDetectionJob("b", "node-1", 10 * u);

        assertLegacyWouldRemoveANode();
        assertSignals(1, false, "no common survivor");
    }

    public void testRemovalShouldBeAllowedWhenEveryVictimHasACommonSurvivor() {
        nodeCount = 3;
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("a", "node-0", 10 * u);
        runningAnomalyDetectionJob("b", "node-1", 10 * u);
        runningAnomalyDetectionJob("c", "node-2", 10 * u);

        assertSignals(1, true, null);
    }

    public void testFailedInferenceRouteShouldNotMakeAMixedVictim() {
        nodeCount = 3;
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("a", "node-0", 10 * u);
        runningAnomalyDetectionJob("b", "node-1", 10 * u);
        runningAnomalyDetectionJob("c", "node-2", 10 * u);
        inferenceRoute("node-2", Priority.NORMAL, randomFrom(RoutingState.FAILED, RoutingState.STOPPED), 1);

        assertSignals(1, true, null);
    }

    public void testInferenceOnAnotherNodeShouldNotMakeAMixedVictim() {
        nodeCount = 3;
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("a", "node-0", 10 * u);
        runningAnomalyDetectionJob("b", "node-1", 10 * u);
        inferenceRoute("node-2", Priority.NORMAL, RoutingState.STARTED, 1);

        assertSignals(1, true, null);
    }

    public void testRemovalShouldBeDeniedDuringAShutdown() {
        nodeCount = 3;
        long u = unitOfFreeMemory();
        runningAnomalyDetectionJob("a", "node-0", 10 * u);
        runningAnomalyDetectionJob("b", "node-1", 10 * u);
        shutDown("node-2");

        assertLegacyWouldRemoveANode();
        assertSignals(1, false, "no node removal (unverified)");
    }

    public void testInferenceOnlyTierShouldKeepLegacyRemoval() {
        nodeCount = 3;
        inferenceRoute("node-0", Priority.NORMAL, RoutingState.STARTED, 1);

        assertSignals(1, true, null);
    }

    public void testIdleTierShouldScaleToZeroLikeLegacy() {
        nodeCount = 3;

        assertSignals(0, true, null);
    }
}
