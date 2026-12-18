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
import org.elasticsearch.xpack.core.ml.autoscaling.MlAutoscalingStats.NodeDeletionCost;
import org.elasticsearch.xpack.core.ml.inference.assignment.Priority;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingInfo;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingState;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignment;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignmentMetadata;
import org.elasticsearch.xpack.core.ml.job.config.JobState;
import org.elasticsearch.xpack.core.ml.job.config.JobTaskState;
import org.elasticsearch.xpack.core.ml.job.config.JobTests;
import org.elasticsearch.xpack.core.ml.job.snapshot.upgrade.SnapshotUpgradeState;
import org.elasticsearch.xpack.core.ml.job.snapshot.upgrade.SnapshotUpgradeTaskParams;
import org.elasticsearch.xpack.core.ml.job.snapshot.upgrade.SnapshotUpgradeTaskState;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.job.NodeLoad;
import org.elasticsearch.xpack.ml.job.NodeLoadDetector;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.core.ml.MachineLearningField.USE_AUTO_MACHINE_MEMORY_PERCENT;
import static org.elasticsearch.xpack.ml.MachineLearning.MAX_MACHINE_MEMORY_PERCENT;
import static org.elasticsearch.xpack.ml.MachineLearning.MAX_OPEN_JOBS_PER_NODE;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The removal guard through the production entry, with real tasks and node attributes.
 * Job sizes are fractions of the memory a node offers to jobs after the native code overhead, which is how the allocator sees a node.
 * The legacy check ignores that overhead and the live job limit, and it places the jobs of the least loaded node one by one,
 * so the layouts below are ones that it accepts and the guard does not.
 */
public class MlAutoscalingRemovalGuardTests extends ESTestCase {

    private static final String LOGGER = RemovalGuardGate.class.getCanonicalName();
    private static final String MARKER = RemovalGuardGate.LOG_MARKER;
    private static final String NO_RECEIVING_NODE = "no ML node has jobs that fit together on one other node";

    private final Map<String, Long> jobMemory = new HashMap<>();
    private final PersistentTasksCustomMetadata.Builder tasks = PersistentTasksCustomMetadata.builder();
    private final TrainedModelAssignmentMetadata.Builder inference = TrainedModelAssignmentMetadata.Builder.empty();
    private final Set<String> nodesWithOldConfigVersion = new HashSet<>();
    private NodesShutdownMetadata shutdowns = NodesShutdownMetadata.EMPTY;
    private Settings clusterSettingValues = Settings.EMPTY;
    private int nodeCount = 3;

    private DiscoveryNodes nodes() {
        DiscoveryNodes.Builder builder = DiscoveryNodes.builder();
        for (int i = 0; i < nodeCount; i++) {
            String id = "node-" + i;
            MlConfigVersion configVersion = nodesWithOldConfigVersion.contains(id) ? MlConfigVersion.V_10 : MlConfigVersion.CURRENT;
            builder.add(
                DiscoveryNodeUtils.builder(id)
                    .name(id)
                    .attributes(
                        Map.of(
                            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
                            String.valueOf(ByteSizeValue.ofGb(8).getBytes()),
                            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
                            "100000000",
                            MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR,
                            "4",
                            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
                            configVersion.toString()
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

    /** What a node offers to jobs when the native code overhead is taken off: the allocator's capacity. */
    private long capacity() {
        DiscoveryNodes nodes = nodes();
        ClusterState state = ClusterState.builder(new ClusterName("test")).nodes(nodes).build();
        NodeLoad load = new NodeLoadDetector(memoryTracker()).detectNodeLoad(state, nodes.get("node-0"), 512, 30, false);
        assertThat("the node must have usable ML memory", load.getMaxMlMemory() > 0, equalTo(true));
        return load.getMaxMlMemory() - MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes();
    }

    /** A job memory requirement of the given fraction of {@link #capacity()}. */
    private long fraction(double share) {
        return Math.round(share * capacity());
    }

    private static OpenJobAction.JobParams jobParams(String id) {
        OpenJobAction.JobParams params = new OpenJobAction.JobParams(id);
        params.setJob(JobTests.buildJobBuilder(id).build());
        return params;
    }

    private static PersistentTasksCustomMetadata.Assignment assignment(String nodeId) {
        return new PersistentTasksCustomMetadata.Assignment(nodeId, "test");
    }

    private void anomalyDetectionJob(String id, String nodeId, long memory, OpenJobAction.JobParams params) {
        jobMemory.put(id, memory);
        tasks.addTask(MlTasks.jobTaskId(id), MlTasks.JOB_TASK_NAME, params, assignment(nodeId));
        tasks.updateTaskState(MlTasks.jobTaskId(id), new JobTaskState(JobState.OPENED, 1, null, null));
    }

    private void anomalyDetectionJob(String id, String nodeId, long memory) {
        anomalyDetectionJob(id, nodeId, memory, jobParams(id));
    }

    private void dataFrameAnalyticsJob(String id, String nodeId, long memory) {
        jobMemory.put(id, memory);
        tasks.addTask(
            MlTasks.dataFrameAnalyticsTaskId(id),
            MlTasks.DATA_FRAME_ANALYTICS_TASK_NAME,
            new StartDataFrameAnalyticsAction.TaskParams(id, MlConfigVersion.CURRENT, true),
            assignment(nodeId)
        );
    }

    private void snapshotUpgrade(String jobId, String nodeId, long memory, SnapshotUpgradeState state) {
        jobMemory.put(jobId, memory);
        String taskId = MlTasks.snapshotUpgradeTaskId(jobId, "snapshot");
        tasks.addTask(taskId, MlTasks.JOB_SNAPSHOT_UPGRADE_TASK_NAME, new SnapshotUpgradeTaskParams(jobId, "snapshot"), assignment(nodeId));
        tasks.updateTaskState(taskId, new SnapshotUpgradeTaskState(state, 1, null));
    }

    /** Fills a node with the given fraction of its capacity in anomaly detection or data frame analytics jobs of random kind. */
    private void jobs(String nodeId, int count, double shareEach) {
        for (int i = 0; i < count; i++) {
            String id = nodeId + "-job-" + i;
            if (randomBoolean()) {
                anomalyDetectionJob(id, nodeId, fraction(shareEach));
            } else {
                dataFrameAnalyticsJob(id, nodeId, fraction(shareEach));
            }
        }
    }

    private void deployModel(String nodeId, long estimatedMemory) {
        deployModelOn(estimatedMemory, nodeId);
    }

    /** One deployment with a started allocation on each of the nodes. */
    private void deployModelOn(long estimatedMemory, String... nodeIds) {
        String id = "model-" + String.join("-", nodeIds);
        long memoryWithoutModelBytes = StartTrainedModelDeploymentAction.estimateMemoryUsageBytes(id, 0L, 0L, 0L, 1);
        long modelBytes = (estimatedMemory - memoryWithoutModelBytes) / 2;
        var params = new StartTrainedModelDeploymentAction.TaskParams(
            id,
            id,
            modelBytes,
            1,
            1,
            1024,
            ByteSizeValue.ofBytes(modelBytes),
            Priority.NORMAL,
            0L,
            0L
        );
        TrainedModelAssignment.Builder assignment = TrainedModelAssignment.Builder.empty(params, null);
        for (String nodeId : nodeIds) {
            assignment.addRoutingEntry(nodeId, new RoutingInfo(1, 1, RoutingState.STARTED, ""));
        }
        inference.addNewAssignment(id, assignment);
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

    private ClusterState clusterState() {
        return ClusterState.builder(new ClusterName("test"))
            .nodes(nodes())
            .metadata(
                Metadata.builder()
                    .putCustom(PersistentTasksCustomMetadata.TYPE, tasks.build())
                    .putCustom(NodesShutdownMetadata.TYPE, shutdowns)
                    .putCustom(TrainedModelAssignmentMetadata.NAME, inference.build())
            )
            .build();
    }

    private MlAutoscalingStats stats(RemovalGuardGate gate) {
        PlainActionFuture<MlAutoscalingStats> future = new PlainActionFuture<>();
        MlAutoscalingResourceTracker.getMlAutoscalingStats(
            clusterState(),
            clusterSettings(),
            memoryTracker(),
            Settings.EMPTY,
            gate,
            future
        );
        return future.actionGet();
    }

    /** The guard on its own, to see which node it picks. The wiring is the one of the production entry. */
    private RemovalGuard.Assessment assess() {
        ClusterState state = clusterState();
        MlMemoryTracker tracker = memoryTracker();
        ClusterSettings settings = clusterSettings();
        NodeLoadDetector detector = new NodeLoadDetector(tracker);
        var assignments = TrainedModelAssignmentMetadata.fromState(state);
        return RemovalGuard.assess(
            new MlAutoscalingContext(state),
            tracker,
            state.metadata().nodeShutdowns().getAllNodeIds(),
            node -> detector.detectNodeLoad(
                state,
                assignments,
                node,
                settings.get(MAX_OPEN_JOBS_PER_NODE),
                settings.get(MAX_MACHINE_MEMORY_PERCENT),
                settings.get(USE_AUTO_MACHINE_MEMORY_PERCENT)
            )
        );
    }

    private static MlAutoscalingStats withoutRemoval(MlAutoscalingStats base) {
        return new MlAutoscalingStats(
            base.currentTotalNodes(),
            base.currentPerNodeMemoryBytes(),
            base.currentTotalModelMemoryBytes(),
            base.currentTotalProcessorsInUse(),
            base.wantedMinNodes(),
            base.wantedExtraPerNodeMemoryBytes(),
            base.wantedExtraPerNodeNodeProcessors(),
            base.wantedExtraModelMemoryBytes(),
            base.wantedExtraProcessors(),
            0L,
            base.currentPerNodeMemoryOverheadBytes(),
            base.nodeDeletionCosts()
        );
    }

    /**
     * The legacy stats ask for a removal. With the flag off the stats are the legacy ones and the denial is only logged.
     * With the flag on the removal is gone and nothing else changed.
     */
    private void assertDenied(String expectedLogFragment) {
        MlAutoscalingStats legacy = stats(RemovalGuardGate.NOOP);
        assertThat("legacy autoscaling must ask for a removal", legacy.unwantedNodeMemoryBytesToRemove(), greaterThan(0L));

        try (MockLog mockLog = MockLog.capture(RemovalGuardGate.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "denial logged but not applied",
                    LOGGER,
                    Level.INFO,
                    MARKER + " *" + expectedLogFragment + "*not denied because the guard is not enabled*"
                )
            );
            assertThat(stats(new RemovalGuardGate(false, () -> 0L)), equalTo(legacy));
            mockLog.assertAllExpectationsMatched();
        }
        try (MockLog mockLog = MockLog.capture(RemovalGuardGate.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "denial logged and applied",
                    LOGGER,
                    Level.INFO,
                    MARKER + " *" + expectedLogFragment + "*The removal is denied."
                )
            );
            assertThat(stats(new RemovalGuardGate(true, () -> 0L)), equalTo(withoutRemoval(legacy)));
            mockLog.assertAllExpectationsMatched();
        }
    }

    private void assertRemovalAllowed() {
        MlAutoscalingStats legacy = stats(RemovalGuardGate.NOOP);
        assertThat("legacy autoscaling must ask for a removal", legacy.unwantedNodeMemoryBytesToRemove(), greaterThan(0L));
        try (MockLog mockLog = MockLog.capture(RemovalGuardGate.class)) {
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("no denial", LOGGER, Level.INFO, MARKER + "*"));
            assertThat(stats(new RemovalGuardGate(true, () -> 0L)), equalTo(legacy));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /**
     * Three small jobs on node-0, one big job on each other node. The batch of node-0 needs 0.54 and each other node has 0.45 free.
     * Node-0 is the least loaded node, so legacy models its removal and spreads the three jobs.
     */
    private void reviewScenario() {
        jobs("node-0", 3, 0.18);
        jobs("node-1", 1, 0.55);
        jobs("node-2", 1, 0.55);
    }

    /** The newest node can be removed: its job needs 0.1 and every other node has more free. */
    private void removableScenario() {
        jobs("node-0", 1, 0.1);
        jobs("node-1", 1, 0.3);
        jobs("node-2", 1, 0.3);
    }

    public void testNoRetiringNodeWhenEveryNodeIsUnsafe() {
        reviewScenario();
        assertDenied(NO_RECEIVING_NODE);
    }

    public void testSnapshotUpgradeCountsInTheBatchOfAJobs() {
        // Legacy autoscaling does not see snapshot upgrades: it moves two jobs of 0.18 and finds room.
        jobs("node-0", 2, 0.18);
        snapshotUpgrade("node-0-upgrade", "node-0", fraction(0.18), SnapshotUpgradeState.LOADING_OLD_STATE);
        jobs("node-1", 1, 0.55);
        jobs("node-2", 1, 0.55);
        assertDenied(NO_RECEIVING_NODE);
    }

    public void testJobSlotsOfTheReceivingNodeAreChecked() {
        // The live limit is 4 jobs per node and the nodes hold 3, 4 and 4. No node has room for the jobs of another node.
        // The legacy check reads the limit from the node settings and finds room.
        clusterSettingValues = Settings.builder().put(MAX_OPEN_JOBS_PER_NODE.getKey(), 4).build();
        jobs("node-0", 3, 0.1);
        jobs("node-1", 4, 0.1);
        jobs("node-2", 4, 0.1);
        assertDenied(NO_RECEIVING_NODE);
    }

    public void testReceivingNodeMustAcceptTheJobsAccordingToTheAllocator() {
        // Every job needs a node that supports its model snapshot, and every node is too old, so no job fits on another node.
        nodesWithOldConfigVersion.addAll(Set.of("node-0", "node-1", "node-2"));
        snapshotBoundJob("node-0-job", "node-0", 0.1);
        snapshotBoundJob("node-1-job", "node-1", 0.3);
        snapshotBoundJob("node-2-job", "node-2", 0.3);
        assertDenied(NO_RECEIVING_NODE);
    }

    public void testAnotherNodeRetiresWhenTheLeastLoadedNodeHasNoReceivingNode() {
        // Legacy models the removal of node-0, the least loaded node. Its job needs a recent node and the others are too old.
        // The plain jobs of node-1 and node-2 each fit on the other node, so one of them can go.
        nodesWithOldConfigVersion.addAll(Set.of("node-1", "node-2"));
        snapshotBoundJob("node-0-job", "node-0", 0.1);
        jobs("node-1", 1, 0.3);
        jobs("node-2", 1, 0.3);
        assertRemovalAllowed();
        assertThat(assess().retiringNode().getId(), equalTo("node-1"));
    }

    public void testInferenceOnReceivingNodesIsCounted() {
        // The models take 0.42 on node-1 and node-2. Node-0 needs 0.54 and no other node has that free. The job of node-1
        // and its model need 0.52 and node-0 and node-2 have 0.46 and 0.48 free.
        jobs("node-0", 3, 0.18);
        jobs("node-1", 1, 0.1);
        deployModel("node-1", fraction(0.42));
        jobs("node-2", 1, 0.1);
        deployModel("node-2", fraction(0.42));
        assertDenied(NO_RECEIVING_NODE);
    }

    public void testInferenceMemoryOfTheRetiringNodeIsCounted() {
        // The job of node-0 needs a node that supports its model snapshot, and node-2 is too old, so node-1 is its only receiving node.
        // Node-1 has 0.45 free: the job needs 0.18, but the model of node-0 needs 0.3 more, together 0.48.
        // The jobs of node-1 and node-2 fit nowhere else, so every node is unsafe.
        nodesWithOldConfigVersion.add("node-2");
        snapshotBoundJob("node-0-job", "node-0", 0.18);
        deployModel("node-0", fraction(0.3));
        jobs("node-1", 1, 0.55);
        jobs("node-2", 1, 0.53);
        assertDenied(NO_RECEIVING_NODE);
    }

    public void testInferenceOnAThirdNodeIsStillCounted() {
        // The model of node-0 also runs on node-2, so it stays up there. Yet the rebalancer may restore the lost allocation on node-1
        // before the job of node-0 is placed, so the guard charges it: 0.18 + 0.3 does not fit the 0.35 free on node-1.
        // The jobs of the other nodes fit nowhere else. Legacy needs node-3 to hold the model, so there are four nodes.
        nodeCount = 4;
        nodesWithOldConfigVersion.addAll(Set.of("node-2", "node-3"));
        snapshotBoundJob("node-0-job", "node-0", 0.18);
        deployModelOn(fraction(0.3), "node-0", "node-2");
        jobs("node-1", 1, 0.65);
        jobs("node-2", 1, 0.55);
        jobs("node-3", 1, 0.6);
        assertDenied(NO_RECEIVING_NODE);
    }

    public void testInferenceAlreadyOnTheReceivingNodeIsNotCharged() {
        // The model runs on both nodes, so removing node-0 loads nothing on node-1. Node-1 has 0.4 free: the job of node-0 needs 0.18.
        // Charging the model again (0.48) would make node-0 unsafe and node-1 would retire instead.
        nodeCount = 2;
        jobs("node-0", 1, 0.18);
        deployModelOn(fraction(0.3), "node-0", "node-1");
        jobs("node-1", 1, 0.3);
        assertThat(assess().retiringNode().getId(), equalTo("node-0"));
    }

    public void testRetiringNodeHasTheLeastJobMemory() {
        removableScenario();
        assertThat(assess().retiringNode().getId(), equalTo("node-0"));
    }

    public void testRetiringNodeTiesGoToTheFewestJobsThenTheName() {
        // Every node moves the same job memory. Node-0 has two jobs and the other nodes have one.
        long half = fraction(0.1);
        anomalyDetectionJob("node-0-job-0", "node-0", half);
        anomalyDetectionJob("node-0-job-1", "node-0", half);
        anomalyDetectionJob("node-1-job", "node-1", 2 * half);
        anomalyDetectionJob("node-2-job", "node-2", 2 * half);
        assertThat(assess().retiringNode().getId(), equalTo("node-1"));
    }

    public void testNodeWithoutJobsRetiresFirst() {
        jobs("node-0", 1, 0.1);
        jobs("node-1", 1, 0.3);
        assertThat(assess().retiringNode().getId(), equalTo("node-2"));
    }

    /** A job that only a node with a recent config version accepts, so that nodes marked old cannot take it. */
    private void snapshotBoundJob(String id, String nodeId, double share) {
        var job = JobTests.buildJobBuilder(id).setModelSnapshotId("snapshot").setModelSnapshotMinVersion(MlConfigVersion.V_11).build();
        var params = new OpenJobAction.JobParams(id);
        params.setJob(job);
        anomalyDetectionJob(id, nodeId, fraction(share), params);
    }

    /** The costs of the three nodes, in the order of the node ids. */
    private static List<NodeDeletionCost> costs(int... costOfNode) {
        return IntStream.range(0, costOfNode.length).mapToObj(i -> new NodeDeletionCost("node-" + i, "node-" + i, costOfNode[i])).toList();
    }

    public void testSafeNodesAreRankedByTheRetiringOrder() {
        // Job memory to move: node-0 0.1, node-1 and node-2 0.3. The tie goes to the node name.
        removableScenario();
        assertThat(stats(RemovalGuardGate.NOOP).nodeDeletionCosts(), equalTo(costs(0, 1, 2)));
    }

    public void testUnsafeNodesGetTheHighestCost() {
        // Node-0 cannot move its job to an old node. Node-1 and node-2 can swap jobs.
        nodesWithOldConfigVersion.addAll(Set.of("node-1", "node-2"));
        snapshotBoundJob("node-0-job", "node-0", 0.1);
        jobs("node-1", 1, 0.3);
        jobs("node-2", 1, 0.3);
        assertThat(stats(RemovalGuardGate.NOOP).nodeDeletionCosts(), equalTo(costs(RemovalGuard.UNSAFE_NODE_COST, 0, 1)));
    }

    public void testEveryNodeIsUnsafe() {
        reviewScenario();
        assertThat(
            stats(RemovalGuardGate.NOOP).nodeDeletionCosts(),
            equalTo(costs(RemovalGuard.UNSAFE_NODE_COST, RemovalGuard.UNSAFE_NODE_COST, RemovalGuard.UNSAFE_NODE_COST))
        );
    }

    public void testCostsDoNotDependOnTheFlag() {
        removableScenario();
        assertThat(stats(new RemovalGuardGate(true, () -> 0L)).nodeDeletionCosts(), equalTo(costs(0, 1, 2)));
        assertThat(stats(new RemovalGuardGate(false, () -> 0L)).nodeDeletionCosts(), equalTo(costs(0, 1, 2)));
    }

    public void testNodesAreNotRankedWithoutAnythingToCheck() {
        // Equal costs also overwrite the costs of an earlier scale-down.
        assertThat(stats(RemovalGuardGate.NOOP).nodeDeletionCosts(), equalTo(costs(0, 0, 0)));
        deployModel("node-0", fraction(0.1));
        assertThat(stats(RemovalGuardGate.NOOP).nodeDeletionCosts(), equalTo(costs(0, 0, 0)));
    }

    public void testNodesAreNotRankedWhileDenied() {
        removableScenario();
        shutDown("node-1");
        assertThat(stats(RemovalGuardGate.NOOP).nodeDeletionCosts(), equalTo(costs(0, 0, 0)));
    }

    public void testJobsNextToInferenceAreChecked() {
        // node-0 has a job and a model. The model is left to the legacy check, the job fits on both other nodes.
        jobs("node-0", 1, 0.1);
        deployModel("node-0", fraction(0.1));
        jobs("node-1", 1, 0.3);
        jobs("node-2", 1, 0.3);
        assertRemovalAllowed();
    }

    public void testShutdownDeniesRemoval() {
        removableScenario();
        shutDown("node-" + randomIntBetween(0, 2));
        assertDenied("an ML node is shutting down");
    }

    public void testSnapshotUpgradeSavingNewStateDeniesRemoval() {
        removableScenario();
        snapshotUpgrade("node-2-upgrade", "node-" + randomIntBetween(0, 2), fraction(0.05), SnapshotUpgradeState.SAVING_NEW_STATE);
        assertDenied("a snapshot upgrade is saving new state");
    }

    public void testUnresolvedJobDeniesRemoval() {
        removableScenario();
        // A task without a job config cannot be checked for compatibility.
        anomalyDetectionJob("node-1-no-config", "node-1", fraction(0.05), new OpenJobAction.JobParams("node-1-no-config"));
        assertDenied("a job or a node load could not be resolved");
    }

    public void testRemovalIsAllowedWhenARetiringNodeExists() {
        removableScenario();
        assertRemovalAllowed();
    }

    public void testInferenceOnlyTierKeepsLegacyDecision() {
        deployModel("node-0", fraction(0.1));
        assertRemovalAllowed();
    }

    public void testIdleTierKeepsLegacyDecision() {
        assertRemovalAllowed();
        assertThat(assess().retiringNode(), nullValue());
    }
}
