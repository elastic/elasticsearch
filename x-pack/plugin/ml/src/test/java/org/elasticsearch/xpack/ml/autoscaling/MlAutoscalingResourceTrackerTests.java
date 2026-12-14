/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.autoscaling;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.LatchedActionListener;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.transport.TransportAddress;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.persistent.PersistentTasks;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.core.ml.MachineLearningField;
import org.elasticsearch.xpack.core.ml.MlTasks;
import org.elasticsearch.xpack.core.ml.action.OpenJobAction;
import org.elasticsearch.xpack.core.ml.action.StartTrainedModelDeploymentAction;
import org.elasticsearch.xpack.core.ml.autoscaling.MlAutoscalingStats;
import org.elasticsearch.xpack.core.ml.inference.assignment.AdaptiveAllocationsSettings;
import org.elasticsearch.xpack.core.ml.inference.assignment.AssignmentState;
import org.elasticsearch.xpack.core.ml.inference.assignment.Priority;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingInfo;
import org.elasticsearch.xpack.core.ml.inference.assignment.RoutingState;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignment;
import org.elasticsearch.xpack.core.ml.inference.assignment.TrainedModelAssignmentTests;
import org.elasticsearch.xpack.core.ml.job.config.JobState;
import org.elasticsearch.xpack.core.ml.job.config.JobTaskState;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;
import org.elasticsearch.xpack.ml.utils.NativeMemoryCalculator;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.ml.autoscaling.MlAutoscalingResourceTracker.MlDummyAutoscalingEntity;
import static org.elasticsearch.xpack.ml.autoscaling.MlAutoscalingResourceTracker.MlJobRequirements;
import static org.elasticsearch.xpack.ml.job.JobNodeSelector.AWAITING_LAZY_ASSIGNMENT;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MlAutoscalingResourceTrackerTests extends ESTestCase {

    public void testGetMemoryAndProcessors() throws InterruptedException {
        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext();
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);

        long memory = randomLongBetween(100, 1_000_000);
        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-1", memory, "ml-2", memory),
                memory / 2,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(2, stats.currentTotalNodes());
                assertEquals(0, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );

        // simulate 1 small, 1 bigger node
        long smallNodeMemory = randomLongBetween(0, memory / 2);
        long largeNodeMemory = randomLongBetween(memory / 2 + 1, memory);
        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-1", smallNodeMemory, "ml-2", largeNodeMemory),
                memory / 2,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(0, stats.currentPerNodeMemoryBytes());
                assertEquals(2, stats.currentTotalNodes());
                assertEquals(0, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );

        // Simulate 1 node & 1 "dummy" task requiring 1 processor and the same memory as the other node
        // We don't expect any extra memory or processor usage in this situation.
        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-1", smallNodeMemory, "ml-2", largeNodeMemory),
                memory / 2,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(memory / 2, 1),
                1,
                listener
            ),
            stats -> {
                assertEquals(0, stats.currentPerNodeMemoryBytes());
                assertEquals(2, stats.currentTotalNodes());
                assertEquals(0, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.wantedExtraModelMemoryBytes());
                assertEquals(0, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    public void testScaleUpByProcessorsWhenAlreadyStarted() throws InterruptedException, IOException {
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);

        long memory = randomLongBetween(100, 1_000_000);
        var taskParams1 = new StartTrainedModelDeploymentAction.TaskParams(
            randomAlphaOfLength(10),
            randomAlphaOfLength(10),
            memory,
            2,
            1,
            randomIntBetween(1, 10000),
            randomBoolean() ? null : ByteSizeValue.ofBytes(randomLongBetween(0, memory)),
            Priority.NORMAL,
            memory,
            memory
        );

        var taskParams2 = new StartTrainedModelDeploymentAction.TaskParams(
            randomAlphaOfLength(10),
            randomAlphaOfLength(10),
            memory,
            randomIntBetween(3, 80),
            1,
            randomIntBetween(1, 10000),
            randomBoolean() ? null : ByteSizeValue.ofBytes(randomLongBetween(0, memory)),
            Priority.NORMAL,
            memory,
            memory
        );

        var randomAssignment1 = TrainedModelAssignmentTests.randomInstanceBuilder(taskParams1, AssignmentState.STARTED)
            .clearNodeRoutingTable()
            .addRoutingEntry("ml-1", new RoutingInfo(2, 2, RoutingState.STARTED, ""))
            .build();

        var randomAssignment2 = TrainedModelAssignmentTests.randomInstanceBuilder(taskParams2, AssignmentState.STARTED)
            .clearNodeRoutingTable()
            .addRoutingEntry("ml-2", new RoutingInfo(2, 2, RoutingState.STARTED, ""))
            .build();

        List<DiscoveryNode> nodes = new ArrayList<>(
            Stream.of(randomAssignment1.getNodeRoutingTable().values())
                .map(r -> mock(DiscoveryNode.class))
                .peek(n -> when(n.getRoles()).thenReturn(Set.of(DiscoveryNodeRole.ML_ROLE)))
                .peek(n -> when(n.getAttributes()).thenReturn(Map.of(MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR, "2.0")))
                .toList()
        );
        nodes.addAll(
            Stream.of(randomAssignment2.getNodeRoutingTable().values())
                .map(r -> mock(DiscoveryNode.class))
                .peek(n -> when(n.getRoles()).thenReturn(Set.of(DiscoveryNodeRole.ML_ROLE)))
                .peek(n -> when(n.getAttributes()).thenReturn(Map.of(MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR, "2.0")))
                .toList()
        );
        MlAutoscalingContext scaleUpContext = new MlAutoscalingContext(
            List.of(),
            List.of(),
            List.of(),
            Map.of("deployment-1", randomAssignment1, "deployment-2", randomAssignment2),
            nodes,
            null
        );

        int expectedProcessorsPerNode = scaleUpContext.modelAssignments.values()
            .stream()
            .map(TrainedModelAssignment::getTaskParams)
            .mapToInt(StartTrainedModelDeploymentAction.TaskParams::getThreadsPerAllocation)
            .max()
            .orElse(0);
        int expectedTotalProccessors = scaleUpContext.modelAssignments.values()
            .stream()
            .map(TrainedModelAssignment::getTaskParams)
            .mapToInt(tp -> tp.getNumberOfAllocations() * tp.getThreadsPerAllocation())
            .sum();
        int existantProccessors = scaleUpContext.modelAssignments.values()
            .stream()
            .map(TrainedModelAssignment::getNodeRoutingTable)
            .mapToInt(m -> m.values().stream().mapToInt(RoutingInfo::getTargetAllocations).sum()) // threads == 1
            .sum();
        int extraProcessors = expectedTotalProccessors - existantProccessors;

        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                scaleUpContext,
                mockTracker,
                Map.of("ml-1", memory, "ml-2", memory),
                memory,
                2,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(2, stats.currentTotalNodes());
                assertEquals(extraProcessors, stats.wantedExtraProcessors());
                assertEquals(expectedProcessorsPerNode, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.wantedExtraModelMemoryBytes());
                assertEquals(0, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    public void testScaleUpByProcessorsWhenStarting() throws InterruptedException {
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);
        long memory = randomLongBetween(100, 1_000_000);
        long model_size = randomLongBetween(10, 10_000_000);
        var taskParams = new StartTrainedModelDeploymentAction.TaskParams(
            randomAlphaOfLength(10),
            randomAlphaOfLength(10),
            model_size,
            randomIntBetween(5, 10),
            1,
            randomIntBetween(1, 10000),
            randomBoolean() ? null : ByteSizeValue.ofBytes(randomNonNegativeLong()),
            Priority.NORMAL,
            model_size,
            model_size
        );

        var randomAssignment = TrainedModelAssignmentTests.randomInstanceBuilder(taskParams, AssignmentState.STARTING)
            .setAssignmentState(AssignmentState.STARTING)
            .setNumberOfAllocations(0)
            .clearNodeRoutingTable()
            .build();

        List<DiscoveryNode> nodes = Stream.of("ml-1", "ml-2")
            .map(n -> mock(DiscoveryNode.class))
            .peek(n -> when(n.getRoles()).thenReturn(Set.of(DiscoveryNodeRole.ML_ROLE)))
            .peek(n -> when(n.getAttributes()).thenReturn(Map.of(MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR, "2.0")))
            .toList();

        MlAutoscalingContext scaleUpContext = new MlAutoscalingContext(List.of(), List.of(), List.of(), Map.of(), nodes, null);

        int expectedTotalProccessors = scaleUpContext.modelAssignments.values()
            .stream()
            .map(TrainedModelAssignment::getTaskParams)
            .mapToInt(tp -> tp.getNumberOfAllocations() * tp.getThreadsPerAllocation())
            .sum();
        int existantProccessors = scaleUpContext.modelAssignments.values()
            .stream()
            .map(TrainedModelAssignment::getNodeRoutingTable)
            .mapToInt(m -> m.values().stream().mapToInt(RoutingInfo::getTargetAllocations).sum())
            .sum();
        int extraProcessors = expectedTotalProccessors - existantProccessors;

        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                scaleUpContext,
                mockTracker,
                Map.of("ml-1", memory, "ml-2", memory),
                memory,
                2,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(2, stats.currentTotalNodes());
                assertEquals(Math.max(extraProcessors, 0), stats.wantedExtraProcessors());
                assertEquals(extraProcessors > 0 ? 1 : 0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    public void testGetMemoryAndProcessorsScaleUpGivenAwaitingLazyAssignment() throws InterruptedException {
        long memory = 1000000000;
        Map<String, String> nodeAttr = Map.of(
            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
            Long.toString(memory),
            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
            "400000000",
            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
            "7.2.0"
        );
        String jobId = "lazy-job";
        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext(
            List.of(
                new PersistentTasksCustomMetadata.PersistentTask<>(
                    MlTasks.jobTaskId(jobId),
                    MlTasks.JOB_TASK_NAME,
                    new OpenJobAction.JobParams(jobId),
                    1,
                    AWAITING_LAZY_ASSIGNMENT
                )
            ),
            List.of(),
            List.of(),
            Map.of(),
            List.of(
                DiscoveryNodeUtils.builder("ml-1")
                    .name("ml-1")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build(),
                DiscoveryNodeUtils.builder("ml-2")
                    .name("ml-2")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build()
            ),
            PersistentTasksCustomMetadata.builder().build()
        );
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);
        when(mockTracker.getAnomalyDetectorJobMemoryRequirement(jobId)).thenReturn(memory / 4);
        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-1", memory, "ml-2", memory),
                memory / 2,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(2, stats.currentTotalNodes());
                assertEquals(1, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraProcessors());
                assertEquals(0, stats.currentTotalModelMemoryBytes());
                assertEquals(0, stats.currentTotalProcessorsInUse());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(memory / 4, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(memory / 4, stats.wantedExtraModelMemoryBytes());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );

        // As above but allocate an equal amount of memory to a dummy task
        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-1", memory, "ml-2", memory),
                memory / 2,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(memory / 4, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(2, stats.currentTotalNodes());
                assertEquals(1, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraProcessors());
                assertEquals(memory / 4, stats.currentTotalModelMemoryBytes());
                assertEquals(0, stats.currentTotalProcessorsInUse());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(memory / 4, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(memory / 4, stats.wantedExtraModelMemoryBytes());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );

        // As above but also allocate a processor to the dummy task
        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-1", memory, "ml-2", memory),
                memory / 2,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(memory / 4, 1),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(2, stats.currentTotalNodes());
                assertEquals(1, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraProcessors());
                assertEquals(memory / 4, stats.currentTotalModelMemoryBytes());
                assertEquals(1, stats.currentTotalProcessorsInUse());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(memory / 4, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(memory / 4, stats.wantedExtraModelMemoryBytes());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    public void testGetMemoryAndProcessorsScaleUpGivenAwaitingLazyAssignmentButFailed() throws InterruptedException {
        long memory = 1000000000;
        Map<String, String> nodeAttr = Map.of(
            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
            Long.toString(memory),
            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
            "400000000",
            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
            "7.2.0"
        );
        String jobId = "lazy-job";
        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext(
            List.of(
                new PersistentTasksCustomMetadata.PersistentTask<>(
                    new PersistentTasksCustomMetadata.PersistentTask<>(
                        MlTasks.jobTaskId(jobId),
                        MlTasks.JOB_TASK_NAME,
                        new OpenJobAction.JobParams(jobId),
                        1,
                        AWAITING_LAZY_ASSIGNMENT
                    ),
                    new JobTaskState(JobState.FAILED, 1, "a nasty bug", Instant.now())
                )
            ),
            List.of(),
            List.of(),
            Map.of(),
            List.of(
                DiscoveryNodeUtils.builder("ml-1")
                    .name("ml-1")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build(),
                DiscoveryNodeUtils.builder("ml-2")
                    .name("ml-2")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build()
            ),
            PersistentTasksCustomMetadata.builder().build()
        );
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);
        when(mockTracker.getAnomalyDetectorJobMemoryRequirement(jobId)).thenReturn(memory / 4);
        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-1", memory, "ml-2", memory),
                memory / 2,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(memory, stats.unwantedNodeMemoryBytesToRemove());
                assertEquals(2, stats.currentTotalNodes());
                assertEquals(0, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(0, stats.wantedExtraModelMemoryBytes());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    public void testCheckIfJobsCanBeMovedInLeastEfficientWayMemoryOnly() {
        assertEquals(
            0L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(MlJobRequirements.of(10L, 0)),
                Map.of("node_a", MlJobRequirements.of(100L, 0)),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );
        assertEquals(
            10L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(MlJobRequirements.of(10L, 0)),
                Map.of("node_a", MlJobRequirements.of(995L, 0)),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        // equal sizes fit on all nodes
        assertEquals(
            0L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0)
                ),
                Map.of(
                    "node_a",
                    MlJobRequirements.of(976L, 0),
                    "node_b",
                    MlJobRequirements.of(986L, 0),
                    "node_c",
                    MlJobRequirements.of(967L, 0)
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        // run into max open job limit
        assertEquals(
            10L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0)
                ),
                Map.of(
                    "node_a",
                    MlJobRequirements.of(976L, 0, 3),
                    "node_b",
                    MlJobRequirements.of(986L, 0, 3),
                    "node_c",
                    MlJobRequirements.of(967L, 0, 2)
                ),
                1000L,
                10,
                4
            )
        );

        assertEquals(
            0L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0)
                ),
                Map.of(
                    "node_a",
                    MlJobRequirements.of(980L, 0),
                    "node_b",
                    MlJobRequirements.of(990L, 0),
                    "node_c",
                    MlJobRequirements.of(970L, 0)
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        // doesn't fit
        assertEquals(
            10L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0)
                ),
                Map.of(
                    "node_a",
                    MlJobRequirements.of(976L, 0),
                    "node_b",
                    MlJobRequirements.of(986L, 0),
                    "node_c",
                    MlJobRequirements.of(967L, 0)
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );
        assertEquals(
            40L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(40L, 0)
                ),
                Map.of(
                    "node_a",
                    MlJobRequirements.of(976L, 0),
                    "node_b",
                    MlJobRequirements.of(946L, 0),
                    "node_c",
                    MlJobRequirements.of(967L, 0)
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        assertEquals(
            130L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(20L, 0),
                    MlJobRequirements.of(30L, 0),
                    MlJobRequirements.of(40L, 0),
                    MlJobRequirements.of(50L, 0),
                    MlJobRequirements.of(60L, 0),
                    MlJobRequirements.of(70L, 0)
                ), // 280, with better packing this could return 20 + 50
                Map.of(
                    "node_a",
                    MlJobRequirements.of(886L, 0),
                    "node_b",
                    MlJobRequirements.of(926L, 0),
                    "node_c",
                    MlJobRequirements.of(967L, 0)
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        assertEquals(
            70L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(20L, 0),
                    MlJobRequirements.of(30L, 0),
                    MlJobRequirements.of(40L, 0),
                    MlJobRequirements.of(50L, 0),
                    MlJobRequirements.of(60L, 0),
                    MlJobRequirements.of(70L, 0)
                ), // 280, solvable with optimal packing
                Map.of(
                    "node_a",
                    MlJobRequirements.of(886L, 0),
                    "node_b",
                    MlJobRequirements.of(906L, 0),
                    "node_c",
                    MlJobRequirements.of(917L, 0)
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        assertEquals(
            70L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 0),
                    MlJobRequirements.of(20L, 0),
                    MlJobRequirements.of(30L, 0),
                    MlJobRequirements.of(40L, 0),
                    MlJobRequirements.of(50L, 0),
                    MlJobRequirements.of(60L, 0),
                    MlJobRequirements.of(70L, 0)
                ), // 280, solvable with optimal packing
                Map.of(
                    "node_a",
                    MlJobRequirements.of(866L, 0),
                    "node_b",
                    MlJobRequirements.of(886L, 0),
                    "node_c",
                    MlJobRequirements.of(917L, 0)
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        assertEquals(
            500L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(MlJobRequirements.of(500L, 0), MlJobRequirements.of(200L, 0)),
                Map.of("node_a", MlJobRequirements.of(1400L, 0), "node_b", MlJobRequirements.of(1700L, 0)),
                2000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        assertEquals(
            700L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(MlJobRequirements.of(500L, 0), MlJobRequirements.of(200L, 0)),
                Collections.emptyMap(),
                2000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        assertEquals(
            0L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                Collections.emptyList(),
                Collections.emptyMap(),
                2000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        assertEquals(
            0L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                Collections.emptyList(),
                Map.of("node_a", MlJobRequirements.of(1400L, 0), "node_b", MlJobRequirements.of(1700L, 0)),
                2000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );
    }

    public void testCheckIfJobsCanBeMovedInLeastEfficientWayProcessorsAndMemory() {
        assertEquals(
            0L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(MlJobRequirements.of(10L, 2)),
                Map.of("node_a", MlJobRequirements.of(100L, 2)),
                1000L,
                4,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        // fits memory-wise, but not processors
        assertEquals(
            10L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(MlJobRequirements.of(10L, 2)),
                Map.of("node_a", MlJobRequirements.of(100L, 2)),
                1000L,
                3,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );
        // fits processors, but not memory
        assertEquals(
            10L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(MlJobRequirements.of(10L, 1)),
                Map.of("node_a", MlJobRequirements.of(995L, 2)),
                1000L,
                4,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        // fit, but requires some shuffling
        assertEquals(
            0L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1)
                ),
                Map.of(
                    "node_a",
                    MlJobRequirements.of(980L, 3),
                    "node_b",
                    MlJobRequirements.of(980L, 1),
                    "node_c",
                    MlJobRequirements.of(970L, 0)
                ),
                1000L,
                4,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        // special processor placement
        assertEquals(
            0L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 4),
                    MlJobRequirements.of(10L, 3),
                    MlJobRequirements.of(10L, 2),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 0)
                ),
                Map.of(
                    "node_a",
                    MlJobRequirements.of(900L, 3),
                    "node_b",
                    MlJobRequirements.of(920L, 1),
                    "node_c",
                    MlJobRequirements.of(940L, 0),
                    "node_d",
                    MlJobRequirements.of(960L, 0)
                ),
                1000L,
                4,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        // special processor placement, but doesn't fit due to open job limit
        assertEquals(
            30L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 4),
                    MlJobRequirements.of(10L, 3),
                    MlJobRequirements.of(10L, 2),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 0)
                ),
                Map.of(
                    "node_a",
                    MlJobRequirements.of(900L, 3),
                    "node_b",
                    MlJobRequirements.of(920L, 1),
                    "node_c",
                    MlJobRequirements.of(940L, 0, 5),
                    "node_d",
                    MlJobRequirements.of(960L, 0, 4)
                ),
                1000L,
                4,
                5
            )
        );

        // plenty of space, but no processor
        assertEquals(
            40L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1)
                ),
                Map.of(
                    "node_a",
                    MlJobRequirements.of(980L, 3),
                    "node_b",
                    MlJobRequirements.of(980L, 4),
                    "node_c",
                    MlJobRequirements.of(970L, 4)
                ),
                1000L,
                4,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );

        // processor available, but not in combination with memory
        assertEquals(
            30L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                List.of(
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1),
                    MlJobRequirements.of(10L, 1)
                ),
                Map.of(
                    "node_a",
                    MlJobRequirements.of(980L, 1),
                    "node_b",
                    MlJobRequirements.of(980L, 4),
                    "node_c",
                    MlJobRequirements.of(970L, 4)
                ),
                1000L,
                4,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE
            )
        );
    }

    public void testCheckIfOneNodeCouldBeRemovedMemoryOnly() {
        assertEquals(
            true,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(MlJobRequirements.of(100L, 0), MlJobRequirements.of(200L, 0), MlJobRequirements.of(300L, 0)),
                    "node_b",
                    List.of(MlJobRequirements.of(200L, 0), MlJobRequirements.of(300L, 0)),
                    "node_c",
                    List.of(
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0)
                    )
                ),
                600L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );

        assertEquals(
            false,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(MlJobRequirements.of(100L, 0), MlJobRequirements.of(200L, 0), MlJobRequirements.of(300L, 0)),
                    "node_b",
                    List.of(MlJobRequirements.of(280L, 0), MlJobRequirements.of(300L, 0)),
                    "node_c",
                    List.of(
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0)
                    )
                ),
                600L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );

        assertEquals(
            false,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0)
                    )
                ),
                600L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );

        assertEquals(
            false,
            checkIfOneNodeCouldBeRemoved(
                Collections.emptyMap(),
                999L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );

        // solvable case with optimal packing, but not possible if badly packed
        assertEquals(
            false,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(MlJobRequirements.of(100L, 0), MlJobRequirements.of(200L, 0), MlJobRequirements.of(300L, 0)),
                    "node_b",
                    List.of(MlJobRequirements.of(280L, 0), MlJobRequirements.of(300L, 0)),
                    "node_c",
                    List.of(
                        MlJobRequirements.of(500L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0)
                    )
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );

        // same with smaller jobs, that can be re-arranged
        assertEquals(
            true,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(MlJobRequirements.of(100L, 0), MlJobRequirements.of(200L, 0), MlJobRequirements.of(300L, 0)),
                    "node_b",
                    List.of(MlJobRequirements.of(280L, 0), MlJobRequirements.of(300L, 0)),
                    "node_c",
                    List.of(
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0)
                    )
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );

        assertEquals(
            true,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(MlJobRequirements.of(100L, 0), MlJobRequirements.of(200L, 0), MlJobRequirements.of(300L, 0)),
                    "node_b",
                    List.of(MlJobRequirements.of(280L, 0), MlJobRequirements.of(300L, 0)),
                    "node_c",
                    List.of(
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(50L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0)
                    )
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );

        assertEquals(
            true,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(MlJobRequirements.of(100L, 0), MlJobRequirements.of(200L, 0), MlJobRequirements.of(300L, 0)),
                    "node_b",
                    List.of(MlJobRequirements.of(280L, 0), MlJobRequirements.of(325L, 0)),
                    "node_c",
                    List.of(
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(100L, 0),
                        MlJobRequirements.of(50L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0),
                        MlJobRequirements.of(10L, 0)
                    )
                ),
                1000L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );
    }

    public void testCheckIfOneNodeCouldBeRemovedProcessorAndMemory() {
        // plenty of processors and memory
        assertEquals(
            true,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(MlJobRequirements.of(100L, 1), MlJobRequirements.of(200L, 1), MlJobRequirements.of(300L, 1)),
                    "node_b",
                    List.of(MlJobRequirements.of(200L, 1), MlJobRequirements.of(300L, 1)),
                    "node_c",
                    List.of(
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1)
                    )
                ),
                600L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );

        // processors limit
        assertEquals(
            false,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(MlJobRequirements.of(100L, 1), MlJobRequirements.of(200L, 1), MlJobRequirements.of(300L, 1)),
                    "node_b",
                    List.of(MlJobRequirements.of(200L, 1), MlJobRequirements.of(300L, 1)),
                    "node_c",
                    List.of(
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1)
                    )
                ),
                600L,
                2,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );

        // job limit
        assertEquals(
            false,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(MlJobRequirements.of(100L, 1), MlJobRequirements.of(200L, 1), MlJobRequirements.of(300L, 1)),
                    "node_b",
                    List.of(MlJobRequirements.of(200L, 1), MlJobRequirements.of(300L, 1), MlJobRequirements.of(10L, 1)),
                    "node_c",
                    List.of(
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1)
                    )
                ),
                600L,
                10,
                5,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );

        // 1 node with some jobs that require processors
        assertEquals(
            false,
            checkIfOneNodeCouldBeRemoved(
                Map.of(
                    "node_a",
                    List.of(
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 1),
                        MlJobRequirements.of(10L, 3)
                    )
                ),
                600L,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0)
            )
        );
    }

    public void testGetMemoryAndProcessorsScaleDownToZero() throws InterruptedException {
        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext();
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);

        long memory = randomLongBetween(100, 1_000_000);
        long perNodeAvailableModelMemoryInBytes = memory / 2;

        // scale to zero
        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-1", memory),
                perNodeAvailableModelMemoryInBytes,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(1, stats.currentTotalNodes());
                assertEquals(0, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(memory, stats.unwantedNodeMemoryBytesToRemove());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );

        // Dummy task should not affect results
        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-1", memory),
                perNodeAvailableModelMemoryInBytes,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 1),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(1, stats.currentTotalNodes());
                assertEquals(0, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.wantedExtraProcessors());
                assertEquals(memory, stats.unwantedNodeMemoryBytesToRemove());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );

        // 3 nodes with no jobs
        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-1", memory, "ml-2", memory, "ml-3", memory),
                perNodeAvailableModelMemoryInBytes,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(3, stats.currentTotalNodes());
                assertEquals(0, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(memory, stats.unwantedNodeMemoryBytesToRemove());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    // scenario: 3 ml nodes, but only 2 have assigned models
    public void testGetMemoryAndProcessorsScaleDown() throws InterruptedException {
        Map<String, String> nodeAttr = Map.of(
            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
            "1000000000",
            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
            "400000000",
            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
            "7.2.0",
            MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR,
            "2.0"
        );

        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext(
            List.of(),
            List.of(),
            List.of(),
            Map.of(
                "model-1",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-1",
                        "model-1-deployment",
                        400,
                        1,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                ).addRoutingEntry("ml-node-1", new RoutingInfo(1, 1, RoutingState.STARTED, "")).build(),
                "model-2",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-2",
                        "model-2-deployment",
                        400,
                        1,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                ).addRoutingEntry("ml-node-3", new RoutingInfo(1, 1, RoutingState.STARTED, "")).build()
            ),
            List.of(
                DiscoveryNodeUtils.builder("ml-node-1")
                    .name("ml-node-name-1")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build(),
                DiscoveryNodeUtils.builder("ml-node-3")
                    .name("ml-node-name-3")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build()
            ),
            PersistentTasksCustomMetadata.builder().build()
        );
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);

        long memory = 1000000000;
        long perNodeAvailableModelMemoryInBytes = 600000000;

        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-node-1", memory, "ml-node-2", memory, "ml-node-3", memory),
                perNodeAvailableModelMemoryInBytes,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(3, stats.currentTotalNodes());
                assertEquals(1, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(memory, stats.unwantedNodeMemoryBytesToRemove());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    // scenario: 3 ml nodes, could scale down purely considering memory but high availability needs prevent it
    public void testGetMemoryAndProcessorsScaleDownPreventedByMinNodes() throws InterruptedException {
        long memory = 8589934592L;
        Map<String, String> nodeAttr = Map.of(
            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
            Long.toString(memory),
            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
            "3435134976",
            MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR,
            "4.0",
            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
            "11.0.0"
        );
        Settings settings = Settings.builder().put(MachineLearningField.USE_AUTO_MACHINE_MEMORY_PERCENT.getKey(), true).build();
        DiscoveryNode firstNode = DiscoveryNodeUtils.builder("ml-node-1")
            .name("ml-node-name-1")
            .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
            .attributes(nodeAttr)
            .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
            .build();
        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext(
            List.of(),
            List.of(),
            List.of(),
            Map.of(
                ".elser_model_2_linux-x86_64",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        ".elser_model_2_linux-x86_64",
                        ".elser_model_2_linux-x86_64",
                        274756282,
                        4,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                )
                    .addRoutingEntry("ml-node-1", new RoutingInfo(2, 2, RoutingState.STARTED, ""))
                    .addRoutingEntry("ml-node-2", new RoutingInfo(2, 2, RoutingState.STARTED, ""))
                    .build(),
                "intfloat__multilingual-e5-base",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "intfloat__multilingual-e5-base",
                        "intfloat__multilingual-e5-base",
                        1109885608,
                        1,
                        1,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                ).addRoutingEntry("ml-node-3", new RoutingInfo(1, 1, RoutingState.STARTED, "")).build()
            ),
            List.of(
                firstNode,
                DiscoveryNodeUtils.builder("ml-node-2")
                    .name("ml-node-name-2")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build(),
                DiscoveryNodeUtils.builder("ml-node-3")
                    .name("ml-node-name-3")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build()
            ),
            PersistentTasksCustomMetadata.builder().build()
        );
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);

        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-node-1", memory, "ml-node-2", memory, "ml-node-3", memory),
                NativeMemoryCalculator.allowedBytesForMl(firstNode, settings).getAsLong(),
                4,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(3, stats.currentTotalNodes());
                assertEquals(3, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.unwantedNodeMemoryBytesToRemove());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    // scenario: 3 ml nodes, but only 2 have assigned models. This situation would normally result in a scale down but that is prevented
    // by a "dummy" entity having sufficient memory to do so.
    public void testGetMemoryAndProcessorsScaleDownPreventedByDummyEntityMemory() throws InterruptedException {
        Map<String, String> nodeAttr = Map.of(
            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
            "1000000000",
            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
            "400000000",
            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
            "7.2.0",
            MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR,
            "2.0"
        );

        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext(
            List.of(),
            List.of(),
            List.of(),
            Map.of(
                "model-1",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-1",
                        "model-1-deployment",
                        400,
                        1,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                ).addRoutingEntry("ml-node-1", new RoutingInfo(1, 1, RoutingState.STARTED, "")).build(),
                "model-2",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-2",
                        "model-2-deployment",
                        400,
                        1,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                ).addRoutingEntry("ml-node-3", new RoutingInfo(1, 1, RoutingState.STARTED, "")).build()
            ),
            List.of(
                DiscoveryNodeUtils.builder("ml-node-1")
                    .name("ml-node-name-1")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build(),
                DiscoveryNodeUtils.builder("ml-node-3")
                    .name("ml-node-name-3")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build()
            ),
            PersistentTasksCustomMetadata.builder().build()
        );
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);

        long memory = 1000000000;
        long perNodeAvailableModelMemoryInBytes = 600000000;

        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-node-1", memory, "ml-node-2", memory, "ml-node-3", memory),
                perNodeAvailableModelMemoryInBytes,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(perNodeAvailableModelMemoryInBytes, 1),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(perNodeAvailableModelMemoryInBytes + 503318080, stats.currentTotalModelMemoryBytes()); // total model memory
                                                                                                                    // is that
                // configured in the dummy
                // entity plus that used by the
                // trained models.
                assertEquals(5, stats.currentTotalProcessorsInUse()); // account for the extra processor from the dummy entity
                assertEquals(3, stats.currentTotalNodes());
                assertEquals(1, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.wantedExtraProcessors());
                assertEquals(0, stats.wantedExtraModelMemoryBytes());
                assertEquals(0, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    // scenario: 3 ml nodes, but only 2 have assigned models. This situation does result in a scale down since dummy
    // processors alone are not sufficient to prevent it.
    public void testGetMemoryAndProcessorsScaleDownNotPreventedByDummyEntityProcessors() throws InterruptedException {
        Map<String, String> nodeAttr = Map.of(
            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
            "1000000000",
            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
            "400000000",
            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
            "7.2.0",
            MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR,
            "2.0"
        );

        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext(
            List.of(),
            List.of(),
            List.of(),
            Map.of(
                "model-1",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-1",
                        "model-1-deployment",
                        400,
                        1,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                ).addRoutingEntry("ml-node-1", new RoutingInfo(1, 1, RoutingState.STARTED, "")).build(),
                "model-2",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-2",
                        "model-2-deployment",
                        400,
                        1,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                ).addRoutingEntry("ml-node-3", new RoutingInfo(1, 1, RoutingState.STARTED, "")).build()
            ),
            List.of(
                DiscoveryNodeUtils.builder("ml-node-1")
                    .name("ml-node-name-1")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build(),
                DiscoveryNodeUtils.builder("ml-node-3")
                    .name("ml-node-name-3")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build()
            ),
            PersistentTasksCustomMetadata.builder().build()
        );
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);

        long memory = 1000000000;
        long perNodeAvailableModelMemoryInBytes = 600000000;

        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-node-1", memory, "ml-node-2", memory, "ml-node-3", memory),
                perNodeAvailableModelMemoryInBytes,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 9),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(503318080, stats.currentTotalModelMemoryBytes());
                assertEquals(13, stats.currentTotalProcessorsInUse()); // account for the extra processors from the dummy entity
                assertEquals(3, stats.currentTotalNodes());
                assertEquals(1, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.wantedExtraProcessors());
                assertEquals(0, stats.wantedExtraModelMemoryBytes());
                assertEquals(0, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    public void testGetMemoryAndProcessorsScaleDownNotPreventedByDummyEntityAsMemoryTooLow() throws InterruptedException {
        Map<String, String> nodeAttr = Map.of(
            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
            "1000000000",
            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
            "400000000",
            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
            "7.2.0",
            MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR,
            "2.0"
        );

        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext(
            List.of(),
            List.of(),
            List.of(),
            Map.of(
                "model-1",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-1",
                        "model-1-deployment",
                        400,
                        1,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                ).addRoutingEntry("ml-node-1", new RoutingInfo(1, 1, RoutingState.STARTED, "")).build(),
                "model-2",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-2",
                        "model-2-deployment",
                        400,
                        1,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                ).addRoutingEntry("ml-node-3", new RoutingInfo(1, 1, RoutingState.STARTED, "")).build()
            ),
            List.of(
                DiscoveryNodeUtils.builder("ml-node-1")
                    .name("ml-node-name-1")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build(),
                DiscoveryNodeUtils.builder("ml-node-3")
                    .name("ml-node-name-3")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build()
            ),
            PersistentTasksCustomMetadata.builder().build()
        );
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);

        long memory = 1000000000;
        long perNodeAvailableModelMemoryInBytes = 600000000;

        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-node-1", memory, "ml-node-2", memory, "ml-node-3", memory),
                perNodeAvailableModelMemoryInBytes,
                10,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(1024, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(503318080, stats.currentTotalModelMemoryBytes());
                assertEquals(4, stats.currentTotalProcessorsInUse());
                assertEquals(3, stats.currentTotalNodes());
                assertEquals(1, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.wantedExtraProcessors());
                assertEquals(0, stats.wantedExtraModelMemoryBytes());
                assertEquals(0, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    public void testGetMemoryAndProcessorsScaleDownForModelWithZeroAllocations() throws InterruptedException {
        long memory = 1000000000;
        Map<String, String> nodeAttr = Map.of(
            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
            Long.toString(memory),
            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
            "400000000",
            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
            "7.2.0",
            MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR,
            "2.0"
        );

        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext(
            List.of(),
            List.of(),
            List.of(),
            Map.of(
                "model-with-zero-allocations",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-with-zero-allocations",
                        "model-with-zero-allocations-deployment",
                        400,
                        0,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    new AdaptiveAllocationsSettings(true, 0, 4)
                ).build()
            ),
            List.of(
                DiscoveryNodeUtils.builder("ml-node-1")
                    .name("ml-node-name-1")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build()
            ),
            PersistentTasksCustomMetadata.builder().build()
        );
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);

        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-node-1", memory),
                600000000,
                2,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(0, stats.currentTotalModelMemoryBytes());
                assertEquals(0, stats.currentTotalProcessorsInUse());
                assertEquals(1, stats.currentTotalNodes());
                assertEquals(0, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.wantedExtraProcessors());
                assertEquals(0, stats.wantedExtraModelMemoryBytes());
                assertEquals(0, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(memory, stats.unwantedNodeMemoryBytesToRemove());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    public void testGetMemoryAndProcessorsIgnoreThreadsOfModelWithZeroAllocations() throws InterruptedException {
        long memory = 1000000000;
        Map<String, String> nodeAttr = Map.of(
            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
            Long.toString(memory),
            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
            "400000000",
            MachineLearning.ML_CONFIG_VERSION_NODE_ATTR,
            "7.2.0",
            MachineLearning.ALLOCATED_PROCESSORS_NODE_ATTR,
            "2.0"
        );

        MlAutoscalingContext mlAutoscalingContext = new MlAutoscalingContext(
            List.of(),
            List.of(),
            List.of(),
            Map.of(
                "model-with-one-allocation",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-with-one-allocation",
                        "model-with-one-allocation-deployment",
                        400,
                        1,
                        2,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    null
                ).addRoutingEntry("ml-node-1", new RoutingInfo(1, 1, RoutingState.STARTED, "")).build(),
                "model-with-zero-allocations",
                TrainedModelAssignment.Builder.empty(
                    new StartTrainedModelDeploymentAction.TaskParams(
                        "model-with-zero-allocations",
                        "model-with-zero-allocations-deployment",
                        400,
                        0,
                        4,
                        100,
                        null,
                        Priority.NORMAL,
                        0L,
                        0L
                    ),
                    new AdaptiveAllocationsSettings(true, 0, 4)
                ).build()
            ),
            List.of(
                DiscoveryNodeUtils.builder("ml-node-1")
                    .name("ml-node-name-1")
                    .address(new TransportAddress(InetAddress.getLoopbackAddress(), 9300))
                    .attributes(nodeAttr)
                    .roles(Set.of(DiscoveryNodeRole.ML_ROLE))
                    .build()
            ),
            PersistentTasksCustomMetadata.builder().build()
        );
        MlMemoryTracker mockTracker = mock(MlMemoryTracker.class);

        this.<MlAutoscalingStats>assertAsync(
            listener -> getMemoryAndProcessors(
                mlAutoscalingContext,
                mockTracker,
                Map.of("ml-node-1", memory),
                600000000,
                2,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0, 0),
                1,
                listener
            ),
            stats -> {
                assertEquals(memory, stats.currentPerNodeMemoryBytes());
                assertEquals(251659040, stats.currentTotalModelMemoryBytes());
                assertEquals(2, stats.currentTotalProcessorsInUse());
                assertEquals(1, stats.currentTotalNodes());
                assertEquals(1, stats.wantedMinNodes());
                assertEquals(0, stats.wantedExtraPerNodeNodeProcessors());
                assertEquals(0, stats.wantedExtraProcessors());
                assertEquals(0, stats.wantedExtraModelMemoryBytes());
                assertEquals(0, stats.wantedExtraPerNodeMemoryBytes());
                assertEquals(0, stats.unwantedNodeMemoryBytesToRemove());
                assertEquals(MachineLearning.NATIVE_EXECUTABLE_CODE_OVERHEAD.getBytes(), stats.currentPerNodeMemoryOverheadBytes());
            }
        );
    }

    // 8GiB ML nodes with 4716MiB of ML memory,
    // AD jobs with a 1024MB model memory limit (1034MiB including the process overhead).
    private static final long NODE_SIZE = ByteSizeValue.ofGb(8).getBytes();
    private static final long NODE_ML_MEMORY = ByteSizeValue.ofMb(4716).getBytes();
    private static final long JOB_MEMORY = ByteSizeValue.ofMb(1034).getBytes();

    /**
     * Six nodes hold four jobs each, leaving a 550MiB hole per node. The 25th job fits on no node although the summed free memory
     * of the tier (3.3GiB) is enough, so the autoscaler must be told that seven nodes are needed.
     */
    public void testFragmentedFreeMemoryShouldRaiseMinNodes() throws InterruptedException {
        List<String> nodes = mlNodeIds(6);
        List<String> assignments = new ArrayList<>();
        for (String node : nodes) {
            assignments.addAll(Collections.nCopies(4, node));
        }
        assignments.add(null);

        assertStats(adJobs(assignments), nodes, Set.of(), JOB_MEMORY, stats -> {
            assertEquals(7, stats.wantedMinNodes());
            assertEquals(JOB_MEMORY, stats.wantedExtraPerNodeMemoryBytes());
            assertEquals(JOB_MEMORY, stats.wantedExtraModelMemoryBytes());
            assertEquals(24 * JOB_MEMORY, stats.currentTotalModelMemoryBytes());
            assertEquals(0, stats.unwantedNodeMemoryBytesToRemove());
        });

        // Once the seventh node runs the job, nothing more is requested and the new node is not removed again.
        List<String> sevenNodes = mlNodeIds(7);
        assignments.set(assignments.size() - 1, sevenNodes.get(6));
        assertStats(adJobs(assignments), sevenNodes, Set.of(), JOB_MEMORY, stats -> {
            assertEquals(1, stats.wantedMinNodes());
            assertEquals(0, stats.wantedExtraModelMemoryBytes());
            assertEquals(0, stats.unwantedNodeMemoryBytesToRemove());
        });
    }

    /**
     * After a rollout all jobs wait for a node and open a few at a time per node. Jobs that wait only for an opening slot
     * must not request nodes.
     */
    public void testJobsWaitingForOpeningSlotShouldNotRaiseMinNodes() throws InterruptedException {
        List<String> nodes = mlNodeIds(6);
        int alreadyOpen = randomIntBetween(0, 2);
        List<String> assignments = new ArrayList<>();
        for (String node : nodes) {
            assignments.addAll(Collections.nCopies(alreadyOpen, node));
        }
        assignments.addAll(Collections.nCopies(24 - 6 * alreadyOpen, null));

        assertStats(adJobs(assignments), nodes, Set.of(), JOB_MEMORY, stats -> {
            assertEquals(1, stats.wantedMinNodes());
            assertEquals((24 - 6 * alreadyOpen) * JOB_MEMORY, stats.wantedExtraModelMemoryBytes());
        });

        // One job more than the six nodes can hold
        assignments.add(null);
        assertStats(adJobs(assignments), nodes, Set.of(), JOB_MEMORY, stats -> assertEquals(7, stats.wantedMinNodes()));
    }

    public void testWaitingJobLargerThanNodeShouldNotRaiseMinNodes() throws InterruptedException {
        List<String> nodes = mlNodeIds(2);
        long jobMemory = NODE_ML_MEMORY;
        assertStats(adJobs(Collections.singletonList(null)), nodes, Set.of(), jobMemory, stats -> {
            // A larger node size is needed, which the autoscaler derives from the per node requirement.
            assertEquals(1, stats.wantedMinNodes());
            assertEquals(jobMemory, stats.wantedExtraPerNodeMemoryBytes());
        });
    }

    public void testShuttingDownNodeShouldNotBeTargetForWaitingJobs() throws InterruptedException {
        List<String> nodes = mlNodeIds(2);
        List<String> assignments = new ArrayList<>(Collections.nCopies(4, nodes.get(1)));
        assignments.add(null);

        assertStats(adJobs(assignments), nodes, Set.of(), JOB_MEMORY, stats -> assertEquals(1, stats.wantedMinNodes()));
        assertStats(adJobs(assignments), nodes, Set.of(nodes.get(0)), JOB_MEMORY, stats -> assertEquals(2, stats.wantedMinNodes()));
    }

    /**
     * When the scale-down check allows removing a node, the jobs of that node must be placeable on the remaining nodes,
     * otherwise the tier would alternate between scaling down and scaling up.
     */
    public void testJobsOfNodeRemovedOnScaleDownShouldNotRaiseMinNodes() {
        for (int iteration = 0; iteration < 200; iteration++) {
            long capacity = randomLongBetween(1000, 100_000);
            int numNodes = randomIntBetween(2, 8);
            int maxOpenJobs = randomIntBetween(2, 20);
            Map<String, List<MlJobRequirements>> jobsByNode = new HashMap<>();
            for (String node : mlNodeIds(numNodes)) {
                List<MlJobRequirements> jobs = new ArrayList<>();
                long used = 0;
                int numJobs = randomIntBetween(0, maxOpenJobs - 1);
                for (int j = 0; j < numJobs; j++) {
                    long memory = randomLongBetween(1, capacity / 2);
                    if (used + memory <= capacity) {
                        jobs.add(MlJobRequirements.of(memory, 0));
                        used += memory;
                    }
                }
                if (jobs.isEmpty() == false) {
                    jobsByNode.put(node, jobs);
                }
            }
            if (jobsByNode.size() < 2) {
                continue;
            }
            Map<String, Long> memoryByNode = new HashMap<>();
            jobsByNode.forEach((node, jobs) -> memoryByNode.put(node, jobs.stream().mapToLong(MlJobRequirements::memory).sum()));
            long minMemory = Collections.min(memoryByNode.values());
            List<String> leastLoaded = memoryByNode.keySet().stream().filter(node -> memoryByNode.get(node) == minMemory).toList();
            if (leastLoaded.size() != 1
                || MlAutoscalingResourceTracker.checkIfOneNodeCouldBeRemoved(
                    jobsByNode,
                    capacity,
                    0,
                    maxOpenJobs,
                    MlDummyAutoscalingEntity.of(0L, 0),
                    true
                ) == false) {
                continue;
            }
            String removed = leastLoaded.get(0);
            List<Long> waiting = jobsByNode.remove(removed).stream().map(MlJobRequirements::memory).toList();
            assertEquals(
                0,
                MlAutoscalingResourceTracker.additionalNodesForWaitingJobs(
                    jobsByNode,
                    jobsByNode.keySet(),
                    waiting,
                    capacity,
                    0,
                    maxOpenJobs
                )
            );
        }
    }

    public void testWaitingJobsNotFittingHolesShouldBePackedOntoNewNodes() {
        // Two nodes with 6 of 10 used, waiting 5, 5, 5, 4: none fits the 4 holes except the 4, so the three 5s need two nodes.
        Map<String, List<MlJobRequirements>> jobsByNode = Map.of(
            "ml-1",
            List.of(MlJobRequirements.of(6, 0)),
            "ml-2",
            List.of(MlJobRequirements.of(6, 0))
        );
        assertEquals(
            2,
            MlAutoscalingResourceTracker.additionalNodesForWaitingJobs(
                jobsByNode,
                List.of("ml-1", "ml-2"),
                List.of(5L, 5L, 5L, 4L),
                10,
                0,
                512
            )
        );
        // An empty current node is a target as well
        assertEquals(
            1,
            MlAutoscalingResourceTracker.additionalNodesForWaitingJobs(
                jobsByNode,
                List.of("ml-1", "ml-2", "ml-3"),
                List.of(5L, 5L, 5L, 4L),
                10,
                0,
                512
            )
        );
    }

    /**
     * The controller scales ML down by one replica and Kubernetes deletes the newest pod, not the least loaded node.
     * Capacity per node is 4686MiB: ml-1 holds 4 x 820MiB, ml-2 9 x 130MiB, ml-3 (newest) 1 x 3983MiB.
     */
    public void testNewestNodeWithUnmovableJobShouldNotBeScaledDown() throws InterruptedException {
        List<String> executors = new ArrayList<>();
        List<Long> memory = new ArrayList<>();
        addJobs(executors, memory, 4, "ml-1", ByteSizeValue.ofMb(820).getBytes());
        addJobs(executors, memory, 9, "ml-2", ByteSizeValue.ofMb(130).getBytes());
        addJobs(executors, memory, 1, "ml-3", ByteSizeValue.ofMb(3983).getBytes());
        int bigJob = executors.size() - 1;

        // ml-2's small jobs fit on ml-1 and ml-3, but the big job on ml-3 fits on no other node.
        assertStats(adJobs(executors), List.of("ml-1", "ml-2", "ml-3"), Set.of(), memory, stats -> {
            assertEquals(1, stats.wantedMinNodes());
            assertEquals(0, stats.unwantedNodeMemoryBytesToRemove());
        });
        // If ml-3 is lost anyway, the waiting big job asks for a third node.
        executors.set(bigJob, null);
        assertStats(adJobs(executors), List.of("ml-1", "ml-2"), Set.of(), memory, stats -> {
            assertEquals(3, stats.wantedMinNodes());
            assertEquals(0, stats.unwantedNodeMemoryBytesToRemove());
        });
    }

    /**
     * The controller does not choose which ML node goes away. When scale-down is recommended, the jobs of every node must fit
     * on the other nodes, or removing that node strands a job and scales the tier up again.
     */
    public void testScaleDownRecommendationShouldHoldForAnyRemovedNode() {
        for (int iteration = 0; iteration < 200; iteration++) {
            long capacity = randomLongBetween(1000, 100_000);
            int numNodes = randomIntBetween(2, 8);
            int maxOpenJobs = randomIntBetween(2, 20);
            Map<String, List<MlJobRequirements>> jobsByNode = new HashMap<>();
            for (String node : mlNodeIds(numNodes)) {
                List<MlJobRequirements> jobs = new ArrayList<>();
                long used = 0;
                int numJobs = randomIntBetween(1, maxOpenJobs - 1);
                for (int j = 0; j < numJobs; j++) {
                    long memory = randomLongBetween(1, capacity);
                    if (used + memory <= capacity) {
                        jobs.add(MlJobRequirements.of(memory, 0));
                        used += memory;
                    }
                }
                jobsByNode.put(node, jobs);
            }
            if (jobsByNode.values().stream().anyMatch(List::isEmpty)
                || MlAutoscalingResourceTracker.checkIfOneNodeCouldBeRemoved(
                    jobsByNode,
                    capacity,
                    0,
                    maxOpenJobs,
                    MlDummyAutoscalingEntity.of(0L, 0),
                    true
                ) == false) {
                continue;
            }
            for (String removed : jobsByNode.keySet()) {
                Map<String, List<MlJobRequirements>> remaining = new HashMap<>(jobsByNode);
                List<Long> waiting = remaining.remove(removed).stream().map(MlJobRequirements::memory).toList();
                assertEquals(
                    "removing [" + removed + "] from " + jobsByNode + " with capacity " + capacity + " strands jobs",
                    0,
                    MlAutoscalingResourceTracker.additionalNodesForWaitingJobs(
                        remaining,
                        remaining.keySet(),
                        waiting,
                        capacity,
                        0,
                        maxOpenJobs
                    )
                );
            }
        }
    }

    /**
     * Nodes have 4716MiB of ML memory and 30MiB of it is native code overhead, so a node holds 4686MiB of jobs.
     * Two nodes with 2 x 2350MiB cannot merge onto one node, although 4700MiB is below 4716MiB.
     */
    public void testNativeCodeOverheadShouldDecideScaleDown() throws InterruptedException {
        List<String> assignments = List.of("ml-1", "ml-2");
        assertStats(adJobs(assignments), List.of("ml-1", "ml-2"), Set.of(), List.of(2350L * 1024 * 1024, 2350L * 1024 * 1024), stats -> {
            assertEquals(0, stats.unwantedNodeMemoryBytesToRemove());
        });
        // 4600MiB fits on one node, so the same layout scales down and the zero above is caused by the overhead
        assertStats(adJobs(assignments), List.of("ml-1", "ml-2"), Set.of(), List.of(2300L * 1024 * 1024, 2300L * 1024 * 1024), stats -> {
            assertEquals(NODE_SIZE, stats.unwantedNodeMemoryBytesToRemove());
        });
    }

    public void testNodeWithoutFreeJobSlotShouldNotFailScaleDownCheck() {
        // node_a has no free job slot, so the 500 job of node_b has no destination
        Map<String, List<MlJobRequirements>> jobsByNode = Map.of(
            "node_a",
            List.of(MlJobRequirements.of(100L, 0), MlJobRequirements.of(100L, 0)),
            "node_b",
            List.of(MlJobRequirements.of(500L, 0))
        );
        assertEquals(
            500L,
            MlAutoscalingResourceTracker.checkIfJobsCanBeMovedInLeastEfficientWay(
                jobsByNode.get("node_b"),
                Map.of("node_a", MlJobRequirements.of(200L, 0, 2)),
                1000L,
                0,
                2
            )
        );
        assertFalse(
            MlAutoscalingResourceTracker.checkIfOneNodeCouldBeRemoved(jobsByNode, 1000L, 0, 2, MlDummyAutoscalingEntity.of(0L, 0), true)
        );
    }

    public void testNodeWithSplittableAllocationsShouldNotBlockScaleDown() {
        // node_a runs two one-thread allocations (500, 2 processors) and could be drained by moving one allocation to each other node.
        Map<String, List<MlJobRequirements>> jobsByNode = Map.of(
            "node_a",
            List.of(MlJobRequirements.of(500L, 2)),
            "node_b",
            List.of(MlJobRequirements.of(100L, 1)),
            "node_c",
            List.of(MlJobRequirements.of(100L, 1))
        );
        assertTrue(
            MlAutoscalingResourceTracker.checkIfOneNodeCouldBeRemoved(
                jobsByNode,
                1000L,
                2,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                true
            )
        );
    }

    public void testJobOfNodeWithAllocationsShouldBlockScaleDownWhenItFitsNowhere() {
        // node_a also runs an inference allocation, but its 900 AD job fits on neither node_b nor node_c.
        Map<String, List<MlJobRequirements>> jobsByNode = Map.of(
            "node_a",
            List.of(MlJobRequirements.of(900L, 0), MlJobRequirements.of(100L, 2)),
            "node_b",
            List.of(MlJobRequirements.of(200L, 0)),
            "node_c",
            List.of(MlJobRequirements.of(200L, 0))
        );
        assertFalse(
            MlAutoscalingResourceTracker.checkIfOneNodeCouldBeRemoved(
                jobsByNode,
                1000L,
                2,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                true
            )
        );
    }

    public void testCheckIfOneNodeCouldBeRemovedShouldCheckEveryNodeWhenRequested() {
        // node_a is full. The least efficient placement fills node_c first and then cannot place the 300 job, so node_a stays.
        Map<String, List<MlJobRequirements>> jobsByNode = Map.of(
            "node_a",
            List.of(MlJobRequirements.of(100L, 0), MlJobRequirements.of(200L, 0), MlJobRequirements.of(300L, 0)),
            "node_b",
            List.of(MlJobRequirements.of(200L, 0), MlJobRequirements.of(300L, 0)),
            "node_c",
            List.of(
                MlJobRequirements.of(10L, 0),
                MlJobRequirements.of(10L, 0),
                MlJobRequirements.of(10L, 0),
                MlJobRequirements.of(10L, 0),
                MlJobRequirements.of(10L, 0)
            )
        );
        MlDummyAutoscalingEntity noDummy = MlDummyAutoscalingEntity.of(0L, 0);
        int maxJobs = MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE;
        assertTrue(MlAutoscalingResourceTracker.checkIfOneNodeCouldBeRemoved(jobsByNode, 600L, 10, maxJobs, noDummy, false));
        assertFalse(MlAutoscalingResourceTracker.checkIfOneNodeCouldBeRemoved(jobsByNode, 600L, 10, maxJobs, noDummy, true));
    }

    public void testJobWithLostNodeAssignmentShouldNotFailStats() throws InterruptedException {
        List<String> nodes = mlNodeIds(3);
        List<String> assignments = List.of(nodes.get(0), nodes.get(1), nodes.get(2), LOST_NODE);
        for (FragmentationAwareScaling scaling : List.of(enabled(), disabled())) {
            try (MockLog mockLog = MockLog.capture(FragmentationAwareScaling.class)) {
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation(
                        "fallback",
                        FragmentationAwareScaling.class.getCanonicalName(),
                        Level.WARN,
                        "Fragmentation-aware autoscaling failed"
                    )
                );
                assertStats(adJobs(assignments), nodes, Set.of(), Collections.nCopies(assignments.size(), JOB_MEMORY), scaling, stats -> {
                    assertEquals(1, stats.wantedMinNodes());
                    assertEquals(NODE_SIZE, stats.unwantedNodeMemoryBytesToRemove());
                });
                mockLog.assertAllExpectationsMatched();
            }
        }
    }

    public void testFailingFragmentationAwareDecisionShouldFallBackToLegacy() throws InterruptedException {
        List<String> nodes = mlNodeIds(6);
        List<String> assignments = new ArrayList<>();
        for (String node : nodes) {
            assignments.addAll(Collections.nCopies(4, node));
        }
        assignments.add(null);
        @SuppressWarnings("unchecked")
        Set<String> failingShutdownSet = mock(Set.class);
        when(failingShutdownSet.contains(anyString())).thenThrow(new IllegalStateException("test"));

        try (MockLog mockLog = MockLog.capture(FragmentationAwareScaling.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "fallback",
                    FragmentationAwareScaling.class.getCanonicalName(),
                    Level.WARN,
                    "[ml_autoscaling_fragmentation] Fragmentation-aware autoscaling failed. Legacy autoscaling is used."
                )
            );
            // The enabled mode would request seven nodes. The failure gives the legacy answer instead of no answer.
            assertStats(
                adJobs(assignments),
                nodes,
                failingShutdownSet,
                Collections.nCopies(assignments.size(), JOB_MEMORY),
                enabled(),
                stats -> assertEquals(1, stats.wantedMinNodes())
            );
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testDivergenceLogShouldNotCountShuttingDownNodesAsActive() throws InterruptedException {
        List<String> nodes = mlNodeIds(6);
        List<String> assignments = new ArrayList<>();
        for (String node : nodes) {
            assignments.addAll(Collections.nCopies(4, node));
        }
        assignments.add(null);
        try (MockLog mockLog = MockLog.capture(FragmentationAwareScaling.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "active nodes",
                    FragmentationAwareScaling.class.getCanonicalName(),
                    Level.INFO,
                    "[1] jobs wait for a node. [5] ML nodes are active."
                )
            );
            assertStats(
                adJobs(assignments),
                nodes,
                Set.of(nodes.get(0)),
                Collections.nCopies(assignments.size(), JOB_MEMORY),
                disabled(),
                stats -> {}
            );
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testFragmentedFreeMemoryShouldNotRaiseMinNodesWhenDisabled() throws InterruptedException {
        List<String> nodes = mlNodeIds(6);
        List<String> assignments = new ArrayList<>();
        for (String node : nodes) {
            assignments.addAll(Collections.nCopies(4, node));
        }
        assignments.add(null);
        assertStats(adJobs(assignments), nodes, Set.of(), Collections.nCopies(assignments.size(), JOB_MEMORY), disabled(), stats -> {
            assertEquals(1, stats.wantedMinNodes());
            assertEquals(JOB_MEMORY, stats.wantedExtraModelMemoryBytes());
        });
    }

    public void testNewestNodeWithUnmovableJobShouldBeScaledDownWhenDisabled() throws InterruptedException {
        List<String> executors = new ArrayList<>();
        List<Long> memory = new ArrayList<>();
        addJobs(executors, memory, 4, "ml-1", ByteSizeValue.ofMb(820).getBytes());
        addJobs(executors, memory, 9, "ml-2", ByteSizeValue.ofMb(130).getBytes());
        addJobs(executors, memory, 1, "ml-3", ByteSizeValue.ofMb(3983).getBytes());

        // Legacy autoscaling checks only the least loaded node ml-2, so it recommends the removal that strands the job of ml-3.
        assertStats(
            adJobs(executors),
            List.of("ml-1", "ml-2", "ml-3"),
            Set.of(),
            memory,
            disabled(),
            stats -> assertEquals(NODE_SIZE, stats.unwantedNodeMemoryBytesToRemove())
        );
    }

    private static void addJobs(List<String> executors, List<Long> memory, int count, String node, long jobMemory) {
        executors.addAll(Collections.nCopies(count, node));
        memory.addAll(Collections.nCopies(count, jobMemory));
    }

    private static List<String> mlNodeIds(int count) {
        return IntStream.rangeClosed(1, count).mapToObj(i -> "ml-" + i).toList();
    }

    /** Executor name of a job whose node left the cluster. It has no executor node and no lazy assignment. */
    private static final String LOST_NODE = "<lost-node>";

    /** AD job tasks, one per entry: the executor node id, {@link #LOST_NODE}, or null for a job awaiting lazy assignment. */
    private static MlAutoscalingContext adJobs(List<String> executorNodes) {
        List<PersistentTasksCustomMetadata.PersistentTask<?>> tasks = new ArrayList<>();
        for (int i = 0; i < executorNodes.size(); i++) {
            String jobId = "job-" + i;
            String node = executorNodes.get(i);
            tasks.add(
                new PersistentTasksCustomMetadata.PersistentTask<>(
                    MlTasks.jobTaskId(jobId),
                    MlTasks.JOB_TASK_NAME,
                    new OpenJobAction.JobParams(jobId),
                    i,
                    node == null ? AWAITING_LAZY_ASSIGNMENT
                        : LOST_NODE.equals(node) ? PersistentTasks.LOST_NODE_ASSIGNMENT
                        : new PersistentTasksCustomMetadata.Assignment(node, "")
                )
            );
        }
        return new MlAutoscalingContext(tasks, List.of(), List.of(), Map.of(), List.of(), PersistentTasksCustomMetadata.builder().build());
    }

    private void assertStats(
        MlAutoscalingContext context,
        List<String> nodes,
        Set<String> shuttingDownNodes,
        long jobMemory,
        Consumer<MlAutoscalingStats> furtherTests
    ) throws InterruptedException {
        assertStats(context, nodes, shuttingDownNodes, Collections.nCopies(context.anomalyDetectionTasks.size(), jobMemory), furtherTests);
    }

    /** Like {@link #assertStats(MlAutoscalingContext, List, Set, long, Consumer)}, with the memory of job-i at index i. */
    private void assertStats(
        MlAutoscalingContext context,
        List<String> nodes,
        Set<String> shuttingDownNodes,
        List<Long> jobMemory,
        Consumer<MlAutoscalingStats> furtherTests
    ) throws InterruptedException {
        assertStats(context, nodes, shuttingDownNodes, jobMemory, enabled(), furtherTests);
    }

    private void assertStats(
        MlAutoscalingContext context,
        List<String> nodes,
        Set<String> shuttingDownNodes,
        List<Long> jobMemory,
        FragmentationAwareScaling scaling,
        Consumer<MlAutoscalingStats> furtherTests
    ) throws InterruptedException {
        MlMemoryTracker memoryTracker = mock(MlMemoryTracker.class);
        when(memoryTracker.getAnomalyDetectorJobMemoryRequirement(anyString())).thenAnswer(
            invocation -> jobMemory.get(Integer.parseInt(invocation.<String>getArgument(0).substring("job-".length())))
        );
        Map<String, Long> nodeSizes = new HashMap<>();
        nodes.forEach(node -> nodeSizes.put(node, NODE_SIZE));
        this.<MlAutoscalingStats>assertAsync(
            listener -> MlAutoscalingResourceTracker.getMemoryAndProcessors(
                context,
                memoryTracker,
                nodeSizes,
                shuttingDownNodes,
                NODE_ML_MEMORY,
                2,
                MachineLearning.DEFAULT_MAX_OPEN_JOBS_PER_NODE,
                MlDummyAutoscalingEntity.of(0L, 0),
                1,
                scaling,
                listener
            ),
            furtherTests
        );
    }

    private static FragmentationAwareScaling enabled() {
        return new FragmentationAwareScaling(true, () -> 0L);
    }

    private static FragmentationAwareScaling disabled() {
        return new FragmentationAwareScaling(false, () -> 0L);
    }

    /** The fragmentation-aware decision on all nodes, with no node shutting down. */
    private static void getMemoryAndProcessors(
        MlAutoscalingContext autoscalingContext,
        MlMemoryTracker mlMemoryTracker,
        Map<String, Long> nodeSizeByMlNode,
        long perNodeAvailableModelMemoryBytes,
        int perNodeAvailableProcessors,
        int maxOpenJobsPerNode,
        MlDummyAutoscalingEntity dummyAutoscalingEntity,
        int allocatedProcessorsScale,
        ActionListener<MlAutoscalingStats> listener
    ) {
        MlAutoscalingResourceTracker.getMemoryAndProcessors(
            autoscalingContext,
            mlMemoryTracker,
            nodeSizeByMlNode,
            Set.of(),
            perNodeAvailableModelMemoryBytes,
            perNodeAvailableProcessors,
            maxOpenJobsPerNode,
            dummyAutoscalingEntity,
            allocatedProcessorsScale,
            enabled(),
            listener
        );
    }

    /** The scale-down check of the least loaded node only, as before the fragmentation-aware mode. */
    private static boolean checkIfOneNodeCouldBeRemoved(
        Map<String, List<MlJobRequirements>> perNodeJobRequirements,
        long perNodeMemoryInBytes,
        int perNodeProcessors,
        int maxOpenJobsPerNode,
        MlDummyAutoscalingEntity dummyAutoscalingEntity
    ) {
        return MlAutoscalingResourceTracker.checkIfOneNodeCouldBeRemoved(
            perNodeJobRequirements,
            perNodeMemoryInBytes,
            perNodeProcessors,
            maxOpenJobsPerNode,
            dummyAutoscalingEntity,
            false
        );
    }

    private <T> void assertAsync(Consumer<ActionListener<T>> function, Consumer<T> furtherTests) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicBoolean listenerCalled = new AtomicBoolean(false);

        LatchedActionListener<T> listener = new LatchedActionListener<>(ActionListener.wrap(r -> {
            assertTrue("listener called more than once", listenerCalled.compareAndSet(false, true));
            furtherTests.accept(r);
        }, e -> {
            assertTrue("listener called more than once", listenerCalled.compareAndSet(false, true));
            fail("got unexpected exception: " + e);
        }), latch);

        function.accept(listener);
        assertTrue("timed out after 5s", latch.await(5, TimeUnit.SECONDS));
    }
}
