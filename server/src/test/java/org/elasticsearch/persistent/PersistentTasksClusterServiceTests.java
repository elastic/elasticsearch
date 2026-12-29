/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.persistent;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateUpdateTask;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.NodesShutdownMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.TriFunction;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata.Assignment;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata.PersistentTask;
import org.elasticsearch.persistent.TestPersistentTasksPlugin.TestClusterParams;
import org.elasticsearch.persistent.TestPersistentTasksPlugin.TestParams;
import org.elasticsearch.persistent.TestPersistentTasksPlugin.TestPersistentTasksExecutor;
import org.elasticsearch.persistent.decider.EnableAssignmentDecider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentBuilder;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static java.util.Collections.singleton;
import static java.util.stream.Collectors.toMap;
import static org.elasticsearch.cluster.metadata.SingleNodeShutdownMetadata.Type.SIGTERM;
import static org.elasticsearch.persistent.PersistentTasks.INITIAL_ASSIGNMENT;
import static org.elasticsearch.persistent.PersistentTasksClusterService.checkMetadataWriteBlock;
import static org.elasticsearch.persistent.PersistentTasksClusterService.persistentTasksChanged;
import static org.elasticsearch.persistent.PersistentTasksExecutor.NO_NODE_FOUND;
import static org.elasticsearch.test.ClusterServiceUtils.createClusterService;
import static org.elasticsearch.test.ClusterServiceUtils.setState;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.core.Is.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class PersistentTasksClusterServiceTests extends ESTestCase {

    /** Needed by {@link ClusterService} **/
    private static ThreadPool threadPool;
    /** Needed by {@link PersistentTasksClusterService} **/
    private ClusterService clusterService;

    private volatile boolean nonClusterStateCondition;

    private PersistentTasksExecutor.Scope scope;

    @BeforeClass
    public static void setUpThreadPool() {
        threadPool = new TestThreadPool(PersistentTasksClusterServiceTests.class.getSimpleName());
    }

    @Before
    public void startClusterService() throws Exception {
        clusterService = createClusterService(threadPool);
        scope = randomFrom(PersistentTasksExecutor.Scope.values());
    }

    @AfterClass
    public static void tearDownThreadPool() {
        terminate(threadPool);
    }

    @After
    public void closeClusterService() throws Exception {
        clusterService.close();
    }

    public void testReassignmentRequired() {
        final PersistentTasksClusterService service = createService(
            (params, candidateNodes, clusterState) -> "never_assign".equals(((TestParams) params).getTestParam())
                ? NO_NODE_FOUND
                : randomNodeAssignment(clusterState.nodes().getAllNodes())
        );

        int numberOfIterations = randomIntBetween(1, 30);
        ClusterState clusterState = initialState();
        for (int i = 0; i < numberOfIterations; i++) {
            boolean significant = randomBoolean();
            ClusterState previousState = clusterState;
            logger.info("inter {} significant: {}", i, significant);
            if (significant) {
                clusterState = significantChange(clusterState);
            } else {
                clusterState = insignificantChange(clusterState);
            }
            ClusterChangedEvent event = new ClusterChangedEvent("test", clusterState, previousState);
            assertThat(dumpEvent(event), service.shouldReassignPersistentTasks(event), equalTo(significant));
        }
    }

    public void testReassignmentRequiredOnMetadataChanges() {
        EnableAssignmentDecider.Allocation allocation = randomFrom(EnableAssignmentDecider.Allocation.values());

        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("_node"))
            .localNodeId("_node")
            .masterNodeId("_node")
            .build();

        boolean unassigned = randomBoolean();
        var tasks = tasksBuilder(null).addTask(
            "_task_1",
            TestPersistentTasksExecutor.NAME,
            null,
            new Assignment(
                unassigned ? null : "_node",
                unassigned ? Assignment.Reason.UNEXPECTED_PRE_9_7 : Assignment.Reason.ASSIGNED,
                "_reason"
            )
        );

        Metadata metadata = updateTasksCustomMetadata(Metadata.builder(), tasks).persistentSettings(
            Settings.builder().put(EnableAssignmentDecider.CLUSTER_TASKS_ALLOCATION_ENABLE_SETTING.getKey(), allocation.toString()).build()
        ).build();

        ClusterState previous = ClusterState.builder(new ClusterName("_name")).nodes(nodes).metadata(metadata).build();

        ClusterState current;

        final boolean changed = randomBoolean();
        if (changed) {
            allocation = randomValueOtherThan(allocation, () -> randomFrom(EnableAssignmentDecider.Allocation.values()));

            current = ClusterState.builder(previous)
                .metadata(
                    Metadata.builder(previous.metadata())
                        .persistentSettings(
                            Settings.builder()
                                .put(EnableAssignmentDecider.CLUSTER_TASKS_ALLOCATION_ENABLE_SETTING.getKey(), allocation.toString())
                                .build()
                        )
                        .build()
                )
                .build();
        } else {
            current = ClusterState.builder(previous).build();
        }

        final ClusterChangedEvent event = new ClusterChangedEvent("test", current, previous);

        final PersistentTasksClusterService service = createService(
            (params, candidateNodes, clusterState) -> randomNodeAssignment(clusterState.nodes().getAllNodes())
        );
        assertThat(dumpEvent(event), service.shouldReassignPersistentTasks(event), equalTo(changed && unassigned));
    }

    public void testReassignTasksWithNoTasks() {
        ClusterState clusterState = initialState();
        assertThat(getPersistentTasks(reassign(clusterState)), nullValue());
    }

    public void testReassignConsidersClusterStateUpdates() {
        ClusterState clusterState = initialState();
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        var tasks = tasksBuilder(getPersistentTasks(clusterState));
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(clusterState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 10));
        int numberOfTasks = randomIntBetween(2, 40);
        for (int i = 0; i < numberOfTasks; i++) {
            addTask(tasks, "assign_one", randomBoolean() ? null : "no_longer_exists");
        }

        Metadata.Builder metadata = updateTasksCustomMetadata(Metadata.builder(clusterState.metadata()), tasks);
        clusterState = builder.metadata(metadata).nodes(nodes).build();
        ClusterState newClusterState = reassign(clusterState);

        var tasksInProgress = getPersistentTasks(newClusterState);
        assertThat(tasksInProgress, notNullValue());
    }

    public void testNonClusterStateConditionAssignment() {
        ClusterState clusterState = initialState();
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        var tasks = tasksBuilder(getPersistentTasks(clusterState));
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(clusterState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 3));
        addTask(tasks, "assign_based_on_non_cluster_state_condition", null);
        Metadata.Builder metadata = updateTasksCustomMetadata(Metadata.builder(clusterState.metadata()), tasks);
        clusterState = builder.metadata(metadata).nodes(nodes).build();

        nonClusterStateCondition = false;
        ClusterState newClusterState = reassign(clusterState);

        var tasksInProgress = getPersistentTasks(newClusterState);
        assertThat(tasksInProgress, notNullValue());
        for (PersistentTask<?> task : tasksInProgress.tasks()) {
            assertThat(task.getExecutorNode(), nullValue());
            assertThat(task.isAssigned(), equalTo(false));
            assertThat(task.getAssignment().getExplanation(), equalTo("non-cluster state condition prevents assignment"));
        }
        assertThat(tasksInProgress.tasks().size(), equalTo(1));

        nonClusterStateCondition = true;
        ClusterState finalClusterState = reassign(newClusterState);

        tasksInProgress = getPersistentTasks(finalClusterState);
        assertThat(tasksInProgress, notNullValue());
        for (PersistentTask<?> task : tasksInProgress.tasks()) {
            assertThat(task.getExecutorNode(), notNullValue());
            assertThat(task.isAssigned(), equalTo(true));
            assertThat(task.getAssignment().getExplanation(), equalTo("test assignment"));
        }
        assertThat(tasksInProgress.tasks().size(), equalTo(1));
    }

    public void testReassignTasks() {
        ClusterState clusterState = initialState();
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        var tasks = tasksBuilder(getPersistentTasks(clusterState));
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(clusterState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 10));
        int numberOfTasks = randomIntBetween(0, 40);
        for (int i = 0; i < numberOfTasks; i++) {
            switch (randomInt(2)) {
                case 0 ->
                    // add an unassigned task that should get assigned because it's assigned to a non-existing node or unassigned
                    addTask(tasks, "assign_me", randomBoolean() ? null : "no_longer_exists");
                case 1 ->
                    // add a task assigned to non-existing node that should not get assigned
                    addTask(tasks, "dont_assign_me", randomBoolean() ? null : "no_longer_exists");
                case 2 -> addTask(tasks, "assign_one", randomBoolean() ? null : "no_longer_exists");
            }
        }
        Metadata.Builder metadata = updateTasksCustomMetadata(Metadata.builder(clusterState.metadata()), tasks);
        clusterState = builder.metadata(metadata).nodes(nodes).build();
        ClusterState newClusterState = reassign(clusterState);

        var tasksInProgress = getPersistentTasks(newClusterState);
        assertThat(tasksInProgress, notNullValue());

        assertThat("number of tasks shouldn't change as a result or reassignment", numberOfTasks, equalTo(tasksInProgress.tasks().size()));

        int assignOneCount = 0;

        for (PersistentTask<?> task : tasksInProgress.tasks()) {
            // explanation should correspond to the action name
            switch (((TestParams) task.getParams()).getTestParam()) {
                case "assign_me":
                    assertThat(task.getExecutorNode(), notNullValue());
                    assertThat(task.isAssigned(), equalTo(true));
                    if (clusterState.nodes().nodeExists(task.getExecutorNode()) == false) {
                        logger.info(getPersistentTasks(clusterState).toString());
                    }
                    assertThat(
                        "task should be assigned to a node that is in the cluster, was assigned to " + task.getExecutorNode(),
                        clusterState.nodes().nodeExists(task.getExecutorNode()),
                        equalTo(true)
                    );
                    assertThat(task.getAssignment().getExplanation(), equalTo("test assignment"));
                    break;
                case "dont_assign_me":
                    assertThat(task.getExecutorNode(), nullValue());
                    assertThat(task.isAssigned(), equalTo(false));
                    assertThat(task.getAssignment().getExplanation(), equalTo("no appropriate nodes found for the assignment"));
                    break;
                case "assign_one":
                    if (task.isAssigned()) {
                        assignOneCount++;
                        assertThat("more than one assign_one tasks are assigned", assignOneCount, lessThanOrEqualTo(1));
                        assertThat(task.getAssignment().getExplanation(), equalTo("test assignment"));
                    } else {
                        assertThat(task.getAssignment().getExplanation(), equalTo("only one task can be assigned at a time"));
                    }
                    break;
                default:
                    fail("Unknown action " + task.getTaskName());
            }
        }
    }

    public void testPersistentTasksChangedNoTasks() {
        DiscoveryNodes nodes = DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("_node_1")).build();

        ClusterState previous = ClusterState.builder(new ClusterName("_name")).nodes(nodes).build();
        ClusterState current = ClusterState.builder(new ClusterName("_name")).nodes(nodes).build();

        assertFalse("persistent tasks unchanged (no tasks)", persistentTasksChanged(new ClusterChangedEvent("test", current, previous)));
    }

    public void testPersistentTasksChangedTaskAdded() {
        DiscoveryNodes nodes = DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("_node_1")).build();

        ClusterState previous = ClusterState.builder(new ClusterName("_name")).nodes(nodes).build();

        var tasks = tasksBuilder(null).addTask(
            "_task_1",
            "test",
            null,
            new Assignment(null, Assignment.Reason.UNEXPECTED_PRE_9_7, "_reason")
        );

        ClusterState current = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .metadata(updateTasksCustomMetadata(Metadata.builder(), tasks))
            .build();

        assertTrue("persistent tasks changed (task added)", persistentTasksChanged(new ClusterChangedEvent("test", current, previous)));
    }

    public void testPersistentTasksChangedTaskRemoved() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("_node_1"))
            .add(DiscoveryNodeUtils.create("_node_2"))
            .build();

        var previousTasks = tasksBuilder(null).addTask(
            "_task_1",
            "test",
            null,
            new Assignment("_node_1", Assignment.Reason.ASSIGNED, "_reason")
        )
            .addTask("_task_2", "test", null, new Assignment("_node_1", Assignment.Reason.ASSIGNED, "_reason"))
            .addTask("_task_3", "test", null, new Assignment("_node_2", Assignment.Reason.ASSIGNED, "_reason"));

        ClusterState previous = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .metadata(updateTasksCustomMetadata(Metadata.builder(), previousTasks))
            .build();

        var currentTasks = tasksBuilder(null).addTask(
            "_task_1",
            "test",
            null,
            new Assignment("_node_1", Assignment.Reason.ASSIGNED, "_reason")
        ).addTask("_task_3", "test", null, new Assignment("_node_2", Assignment.Reason.ASSIGNED, "_reason"));

        ClusterState current = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .metadata(updateTasksCustomMetadata(Metadata.builder(), currentTasks))
            .build();

        assertTrue("persistent tasks changed (task removed)", persistentTasksChanged(new ClusterChangedEvent("test", current, previous)));
    }

    public void testPersistentTasksAssigned() {
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("_node_1"))
            .add(DiscoveryNodeUtils.create("_node_2"))
            .build();

        var previousTasks = tasksBuilder(null).addTask("_task_1", "test", null, new Assignment("_node_1", Assignment.Reason.ASSIGNED, ""))
            .addTask("_task_2", "test", null, new Assignment(null, Assignment.Reason.UNEXPECTED_PRE_9_7, "unassigned"));

        ClusterState previous = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .metadata(updateTasksCustomMetadata(Metadata.builder(), previousTasks))
            .build();

        var currentTasks = tasksBuilder(null).addTask("_task_1", "test", null, new Assignment("_node_1", Assignment.Reason.ASSIGNED, ""))
            .addTask("_task_2", "test", null, new Assignment("_node_2", Assignment.Reason.ASSIGNED, ""));

        ClusterState current = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .metadata(updateTasksCustomMetadata(Metadata.builder(), currentTasks))
            .build();

        assertTrue("persistent tasks changed (task assigned)", persistentTasksChanged(new ClusterChangedEvent("test", current, previous)));
    }

    public void testProjectRemovalTriggersPersistentTasksChangedHook() {
        final var nodes = DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("_node_1")).build();
        final var removedProject = randomUniqueProjectId();
        final var otherProject = randomUniqueProjectId();
        final var removedProjectHadTasks = randomBoolean();

        final var removedProjectBuilder = ProjectMetadata.builder(removedProject);
        if (removedProjectHadTasks) {
            removedProjectBuilder.putCustom(
                PersistentTasksCustomMetadata.TYPE,
                PersistentTasksCustomMetadata.builder()
                    .addTask("_task_1", "test", null, new Assignment("_node_1", Assignment.Reason.ASSIGNED, "_reason"))
                    .build()
            );
        }
        final ClusterState previous = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .putProjectMetadata(ProjectMetadata.builder(otherProject))
            .putProjectMetadata(removedProjectBuilder)
            .build();
        final ClusterState current = ClusterState.builder(new ClusterName("_name"))
            .nodes(nodes)
            .putProjectMetadata(ProjectMetadata.builder(otherProject))
            .build();

        assertEquals(
            "persistent tasks changed iff the removed project had tasks",
            removedProjectHadTasks,
            persistentTasksChanged(new ClusterChangedEvent("test", current, previous))
        );
    }

    public void testPeriodicRecheck() throws Exception {
        ClusterState initialState = initialState();
        ClusterState.Builder builder = ClusterState.builder(initialState);
        var tasks = tasksBuilder(getPersistentTasks(initialState));
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(initialState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 3));
        addTask(tasks, "assign_based_on_non_cluster_state_condition", null);
        Metadata.Builder metadata = updateTasksCustomMetadata(Metadata.builder(initialState.metadata()), tasks);
        ClusterState clusterState = builder.metadata(metadata).nodes(nodes).build();

        nonClusterStateCondition = false;

        boolean shouldSimulateFailure = randomBoolean();
        ClusterService recheckTestClusterService = createStateUpdateClusterState(clusterState, shouldSimulateFailure);
        PersistentTasksClusterService service = createService(
            recheckTestClusterService,
            (params, candidateNodes, currentState) -> assignBasedOnNonClusterStateCondition(candidateNodes)
        );

        ClusterChangedEvent event = new ClusterChangedEvent("test", clusterState, initialState);
        service.clusterChanged(event);
        ClusterState newClusterState = recheckTestClusterService.state();

        {
            var tasksInProgress = getPersistentTasks(newClusterState);
            assertThat(tasksInProgress, notNullValue());
            for (PersistentTask<?> task : tasksInProgress.tasks()) {
                assertThat(task.getExecutorNode(), nullValue());
                assertThat(task.isAssigned(), equalTo(false));
                assertThat(
                    task.getAssignment().getExplanation(),
                    equalTo(
                        shouldSimulateFailure
                            ? "explanation: assign_based_on_non_cluster_state_condition"
                            : "non-cluster state condition prevents assignment"
                    )
                );
            }
            assertThat(tasksInProgress.tasks().size(), equalTo(1));
        }

        nonClusterStateCondition = true;
        service.setRecheckInterval(TimeValue.timeValueMillis(1));

        assertBusy(() -> {
            var tasksInProgress = getPersistentTasks(recheckTestClusterService.state());
            assertThat(tasksInProgress, notNullValue());
            for (PersistentTask<?> task : tasksInProgress.tasks()) {
                assertThat(task.getExecutorNode(), notNullValue());
                assertThat(task.isAssigned(), equalTo(true));
                assertThat(task.getAssignment().getExplanation(), equalTo("test assignment"));
            }
            assertThat(tasksInProgress.tasks().size(), equalTo(1));
        });
    }

    public void testPeriodicRecheckOffMaster() {
        ClusterState initialState = initialState();
        ClusterState.Builder builder = ClusterState.builder(initialState);
        var tasks = tasksBuilder(getPersistentTasks(initialState));
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(initialState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 3));
        addTask(tasks, "assign_based_on_non_cluster_state_condition", null);
        Metadata.Builder metadata = updateTasksCustomMetadata(Metadata.builder(initialState.metadata()), tasks);
        ClusterState clusterState = builder.metadata(metadata).nodes(nodes).build();
        nonClusterStateCondition = false;

        ClusterService recheckTestClusterService = createStateUpdateClusterState(clusterState, false);
        PersistentTasksClusterService service = createService(
            recheckTestClusterService,
            (params, candidateNodes, currentState) -> assignBasedOnNonClusterStateCondition(candidateNodes)
        );

        ClusterChangedEvent event = new ClusterChangedEvent("test", clusterState, initialState);
        service.clusterChanged(event);
        ClusterState newClusterState = recheckTestClusterService.state();

        {
            var tasksInProgress = getPersistentTasks(newClusterState);
            assertThat(tasksInProgress, notNullValue());
            for (PersistentTask<?> task : tasksInProgress.tasks()) {
                assertThat(task.getExecutorNode(), nullValue());
                assertThat(task.isAssigned(), equalTo(false));
                assertThat(task.getAssignment().getExplanation(), equalTo("non-cluster state condition prevents assignment"));
            }
            assertThat(tasksInProgress.tasks().size(), equalTo(1));
        }

        // The rechecker should recheck indefinitely on the master node as the
        // task can never be assigned while nonClusterStateCondition = false
        assertTrue(service.getPeriodicRechecker().isScheduled());

        // Now simulate the node ceasing to be the master
        builder = ClusterState.builder(clusterState);
        nodes = DiscoveryNodes.builder(clusterState.nodes());
        nodes.add(DiscoveryNodeUtils.create("a_new_master_node"));
        nodes.masterNodeId("a_new_master_node");
        ClusterState nonMasterClusterState = builder.nodes(nodes).build();
        event = new ClusterChangedEvent("test", nonMasterClusterState, clusterState);
        service.clusterChanged(event);

        // The service should have cancelled the rechecker on learning it is no longer running on the master node
        assertFalse(service.getPeriodicRechecker().isScheduled());
    }

    public void testUnassignTask() throws InterruptedException {
        ClusterState clusterState = initialState();
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        var tasks = tasksBuilder(getPersistentTasks(clusterState));
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("_node_1"))
            .localNodeId("_node_1")
            .masterNodeId("_node_1")
            .add(DiscoveryNodeUtils.create("_node_2"));

        String unassignedId = addTask(tasks, "unassign", "_node_2");

        Metadata.Builder metadata = updateTasksCustomMetadata(Metadata.builder(clusterState.metadata()), tasks);
        clusterState = builder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);
        PersistentTasksClusterService service = createService(
            (params, candidateNodes, currentState) -> new Assignment("_node_2", Assignment.Reason.ASSIGNED, "test")
        );
        final var countDownLatch = new CountDownLatch(1);
        service.unassignPersistentTask(
            Metadata.DEFAULT_PROJECT_ID,
            unassignedId,
            tasks.getLastAllocationId(),
            Assignment.Reason.LOCALLY_ABORTED,
            "unassignment test",
            ActionTestUtils.assertNoFailureListener(task -> {
                assertThat(task.getAssignment().getExecutorNode(), is(nullValue()));
                assertThat(task.getId(), equalTo(unassignedId));
                assertThat(task.getAssignment().getExplanation(), equalTo("unassignment test"));
                countDownLatch.countDown();
            })
        );

        assertTrue(countDownLatch.await(10, TimeUnit.SECONDS));
    }

    public void testUnassignNonExistentTask() throws InterruptedException {
        ClusterState clusterState = initialState();
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        var tasks = tasksBuilder(getPersistentTasks(clusterState));
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("_node_1"))
            .localNodeId("_node_1")
            .masterNodeId("_node_1")
            .add(DiscoveryNodeUtils.create("_node_2"));

        Metadata.Builder metadata = updateTasksCustomMetadata(Metadata.builder(clusterState.metadata()), tasks);
        clusterState = builder.metadata(metadata).nodes(nodes).build();
        setState(clusterService, clusterState);
        PersistentTasksClusterService service = createService(
            (params, candidateNodes, currentState) -> new Assignment("_node_2", Assignment.Reason.ASSIGNED, "test")
        );
        final var countDownLatch = new CountDownLatch(1);
        service.unassignPersistentTask(
            Metadata.DEFAULT_PROJECT_ID,
            "missing-task",
            tasks.getLastAllocationId(),
            Assignment.Reason.LOCALLY_ABORTED,
            "unassignment test",
            ActionListener.wrap(task -> fail(), e -> {
                assertThat(e, instanceOf(ResourceNotFoundException.class));
                countDownLatch.countDown();
            })
        );

        assertTrue(countDownLatch.await(10, TimeUnit.SECONDS));
    }

    public void testTaskUpdatesForRemovedProjectFailWithResourceNotFound() {
        final var removedProject = randomUniqueProjectId();
        setState(
            clusterService,
            ClusterState.builder(initialState())
                .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("_node_1")).localNodeId("_node_1").masterNodeId("_node_1"))
                .build()
        );
        final PersistentTasksClusterService service = createService((params, candidateNodes, currentState) -> NO_NODE_FOUND);

        final var taskId = randomIdentifier();
        final long allocationId = randomNonNegativeLong();
        final List<Consumer<ActionListener<PersistentTask<?>>>> updates = List.of(
            l -> service.completePersistentTask(removedProject, taskId, allocationId, null, l),
            l -> service.updatePersistentTaskState(removedProject, taskId, allocationId, null, l),
            l -> service.removePersistentTask(removedProject, taskId, l),
            l -> service.unassignPersistentTask(removedProject, taskId, allocationId, Assignment.Reason.LOCALLY_ABORTED, "test", l)
        );
        for (var update : updates) {
            final var e = safeAwaitFailure(update);
            assertThat(e, instanceOf(ResourceNotFoundException.class));
            assertThat(e.getMessage(), containsString(removedProject.id()));
        }
    }

    public void testCheckMetadataWriteBlockForExistingTask() {
        final var projectId = randomUniqueProjectId();
        final var projectTaskId = "project-task";
        final var clusterTaskId = "cluster-task";
        final Metadata metadata = Metadata.builder()
            .putCustom(
                ClusterPersistentTasksCustomMetadata.TYPE,
                ClusterPersistentTasksCustomMetadata.builder()
                    .addTask(clusterTaskId, TestPersistentTasksExecutor.CLUSTER_NAME, new TestClusterParams("c"), INITIAL_ASSIGNMENT)
                    .build()
            )
            .put(
                ProjectMetadata.builder(projectId)
                    .putCustom(
                        PersistentTasksCustomMetadata.TYPE,
                        PersistentTasksCustomMetadata.builder()
                            .addTask(projectTaskId, TestPersistentTasksExecutor.NAME, new TestParams("p"), INITIAL_ASSIGNMENT)
                            .build()
                    )
            )
            .build();
        final var projectResolver = TestProjectResolvers.singleProject(projectId);
        final var clusterResolver = TestProjectResolvers.DEFAULT_PROJECT_ONLY;

        // The project-global block applies to the project's task only; the task is identified by looking up its id in the state
        final ClusterState underDeletion = ClusterState.builder(new ClusterName("test"))
            .metadata(metadata)
            .blocks(ClusterBlocks.builder().addProjectGlobalBlock(projectId, ProjectMetadata.PROJECT_UNDER_DELETION_BLOCK))
            .build();
        assertThat(checkMetadataWriteBlock(underDeletion, projectResolver, projectTaskId), notNullValue());
        assertThat(checkMetadataWriteBlock(underDeletion, clusterResolver, clusterTaskId), nullValue());

        final ClusterState readOnly = ClusterState.builder(new ClusterName("test"))
            .metadata(metadata)
            .blocks(ClusterBlocks.builder().addGlobalBlock(Metadata.CLUSTER_READ_ONLY_BLOCK))
            .build();
        assertThat(checkMetadataWriteBlock(readOnly, projectResolver, projectTaskId), notNullValue());
        assertThat(checkMetadataWriteBlock(readOnly, clusterResolver, clusterTaskId), notNullValue());
    }

    public void testTasksNotAssignedToShuttingDownNodes() {
        for (SingleNodeShutdownMetadata.Type type : List.of(
            SingleNodeShutdownMetadata.Type.RESTART,
            SingleNodeShutdownMetadata.Type.REMOVE,
            SingleNodeShutdownMetadata.Type.SIGTERM
        )) {
            ClusterState clusterState = initialState();
            ClusterState.Builder builder = ClusterState.builder(clusterState);
            var tasks = tasksBuilder(getPersistentTasks(clusterState));
            DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(clusterState.nodes());
            addTestNodes(nodes, randomIntBetween(2, 10));
            int numberOfTasks = randomIntBetween(20, 40);
            for (int i = 0; i < numberOfTasks; i++) {
                addTask(
                    tasks,
                    randomFrom("assign_me", "assign_one", "assign_based_on_non_cluster_state_condition"),
                    randomBoolean() ? null : "no_longer_exists"
                );
            }

            Metadata.Builder metadata = updateTasksCustomMetadata(Metadata.builder(clusterState.metadata()), tasks);
            clusterState = builder.metadata(metadata).nodes(nodes).build();

            // Now that we have a bunch of tasks that need to be assigned, let's
            // mark half the nodes as shut down and make sure they do not have any
            // tasks assigned
            var allNodes = clusterState.nodes();
            var shutdownMetadataMap = allNodes.stream()
                .limit(Math.floorDiv(allNodes.size(), 2))
                .collect(
                    toMap(
                        DiscoveryNode::getId,
                        node -> SingleNodeShutdownMetadata.builder()
                            .setNodeId(node.getId())
                            .setNodeEphemeralId(node.getEphemeralId())
                            .setReason("shutdown for a unit test")
                            .setType(type)
                            .setStartedAtMillis(randomNonNegativeLong())
                            .setGracePeriod(type == SIGTERM ? randomTimeValue() : null)
                            .build()
                    )
                );
            logger.info("--> nodes marked as shutting down: {}", shutdownMetadataMap.keySet());

            ClusterState shutdownState = ClusterState.builder(clusterState)
                .metadata(
                    Metadata.builder(clusterState.metadata())
                        .putCustom(NodesShutdownMetadata.TYPE, new NodesShutdownMetadata(shutdownMetadataMap))
                        .build()
                )
                .build();

            logger.info("--> assigning after marking nodes as shutting down");
            nonClusterStateCondition = randomBoolean();
            clusterState = reassign(shutdownState);
            var tasksInProgress = getPersistentTasks(clusterState);
            assertThat(tasksInProgress, notNullValue());
            Set<String> nodesWithTasks = tasksInProgress.tasks()
                .stream()
                .map(PersistentTask::getAssignment)
                .map(Assignment::getExecutorNode)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
            Set<String> shutdownNodes = shutdownMetadataMap.keySet();

            assertTrue(
                "expected shut down nodes: " + shutdownNodes + " to have no nodes in common with nodes assigned tasks: " + nodesWithTasks,
                Sets.haveEmptyIntersection(shutdownNodes, nodesWithTasks)
            );
        }
    }

    public void testNeedsReassignment() {
        final var nodes = DiscoveryNodes.builder()
            .add(DiscoveryNodeUtils.create("_node_1"))
            .add(DiscoveryNodeUtils.create("_node_2"))
            .build();

        final var service = createService((params, candidates, state) -> randomNodeAssignment(candidates));

        // t1: unassigned, t2: assigned to a node that left, t3: correctly assigned
        final var tasks = tasksBuilder(null).addTask(
            "t1",
            TestPersistentTasksExecutor.NAME,
            new TestParams("test"),
            new Assignment(null, Assignment.Reason.UNEXPECTED_PRE_9_7, "unassigned")
        )
            .addTask(
                "t2",
                TestPersistentTasksExecutor.NAME,
                new TestParams("test"),
                new Assignment("_node_left", Assignment.Reason.ASSIGNED, "assigned to a node that left")
            )
            .addTask(
                "t3",
                TestPersistentTasksExecutor.NAME,
                new TestParams("test"),
                new Assignment("_node_1", Assignment.Reason.ASSIGNED, "assigned")
            )
            .build();

        assertTrue(service.needsReassignment(tasks.getTask("t1"), nodes, null));
        assertTrue(service.needsReassignment(tasks.getTask("t2"), nodes, null));
        assertFalse(service.needsReassignment(tasks.getTask("t3"), nodes, null));
    }

    public void testNeedsReassignmentShuttingDownNode() {
        final var masterNode = DiscoveryNodeUtils.create("_node_1");
        final var workerNode = DiscoveryNodeUtils.create("_node_2");
        final var nodes = DiscoveryNodes.builder()
            .add(masterNode)
            .add(workerNode)
            .localNodeId(masterNode.getId())
            .masterNodeId(masterNode.getId())
            .build();

        for (SingleNodeShutdownMetadata.Type shutdownType : List.of(
            SingleNodeShutdownMetadata.Type.REMOVE,
            SingleNodeShutdownMetadata.Type.RESTART,
            SingleNodeShutdownMetadata.Type.SIGTERM
        )) {
            // Use a unique task name per iteration: PersistentTasksExecutorRegistry's static
            // TASKS_WITH_REASSIGNMENT_ON_SHUTDOWN_DISABLED set persists task name across registry instances.
            final var taskName = TestPersistentTasksExecutor.NAME + "_" + randomIdentifier();
            final var taskParams = new PersistentTaskParams() {
                @Override
                public String getWriteableName() {
                    return taskName;
                }

                @Override
                public void writeTo(StreamOutput out) {}

                @Override
                public XContentBuilder toXContent(XContentBuilder builder, Params params) {
                    return builder;
                }

                @Override
                public TransportVersion getMinimalSupportedVersion() {
                    return TransportVersion.zero();
                }
            };
            final var tasks = tasksBuilder(null).addTask(
                "_task_1",
                taskName,
                taskParams,
                new Assignment(workerNode.getId(), Assignment.Reason.ASSIGNED, "assigned to worker")
            );
            final var previousState = ClusterState.builder(new ClusterName("_name"))
                .nodes(nodes)
                .metadata(updateTasksCustomMetadata(Metadata.builder(), tasks))
                .build();

            SingleNodeShutdownMetadata shutdownMeta = SingleNodeShutdownMetadata.builder()
                .setNodeId(workerNode.getId())
                .setNodeEphemeralId(workerNode.getEphemeralId())
                .setType(shutdownType)
                .setReason("test shutdown")
                .setStartedAtMillis(randomNonNegativeLong())
                .setGracePeriod(shutdownType == SIGTERM ? randomTimeValue() : null)
                .build();

            final var currentState = ClusterState.builder(previousState)
                .metadata(
                    Metadata.builder(previousState.metadata())
                        .putCustom(NodesShutdownMetadata.TYPE, new NodesShutdownMetadata(Map.of(workerNode.getId(), shutdownMeta)))
                        .build()
                )
                .build();
            final var event = new ClusterChangedEvent("test", currentState, previousState);

            // Task with automated reassignment on node shutdown
            assertTrue(
                "should trigger reassignment for opt-in task on " + shutdownType + " node",
                createService(clusterService, (params, candidates, state) -> randomNodeAssignment(candidates), taskName, true)
                    .shouldReassignPersistentTasks(event)
            );

            // Task stays put until the node actually leaves the cluster
            assertFalse(
                "should not trigger reassignment for non-opt-in task on " + shutdownType + " node",
                createService(clusterService, (params, candidates, state) -> randomNodeAssignment(candidates), taskName, false)
                    .shouldReassignPersistentTasks(event)
            );
        }
    }

    public void testReassignTasksMovesOptInTaskOffShuttingDownNode() {
        final var masterNode = DiscoveryNodeUtils.create("master_node");
        final var workerNode = DiscoveryNodeUtils.create("worker_node");
        final var targetNode = DiscoveryNodeUtils.create("target_node");
        final var nodes = DiscoveryNodes.builder()
            .add(masterNode)
            .add(workerNode)
            .add(targetNode)
            .localNodeId(masterNode.getId())
            .masterNodeId(masterNode.getId())
            .build();

        for (SingleNodeShutdownMetadata.Type shutdownType : List.of(
            SingleNodeShutdownMetadata.Type.REMOVE,
            SingleNodeShutdownMetadata.Type.RESTART,
            SingleNodeShutdownMetadata.Type.SIGTERM
        )) {
            // Use a unique task name per iteration: PersistentTasksExecutorRegistry's static
            // TASKS_WITH_REASSIGNMENT_ON_SHUTDOWN_DISABLED set persists task name across registry instances.
            final var taskName = TestPersistentTasksExecutor.NAME + "_" + randomIdentifier();
            final var taskParams = new PersistentTaskParams() {
                @Override
                public String getWriteableName() {
                    return taskName;
                }

                @Override
                public void writeTo(StreamOutput out) {}

                @Override
                public XContentBuilder toXContent(XContentBuilder builder, Params params) {
                    return builder;
                }

                @Override
                public TransportVersion getMinimalSupportedVersion() {
                    return TransportVersion.zero();
                }
            };
            var tasks = tasksBuilder(null).addTask(
                "_task_1",
                taskName,
                taskParams,
                new Assignment(workerNode.getId(), Assignment.Reason.ASSIGNED, "assigned to worker")
            );

            final var shutdownMeta = SingleNodeShutdownMetadata.builder()
                .setNodeId(workerNode.getId())
                .setNodeEphemeralId(workerNode.getEphemeralId())
                .setType(shutdownType)
                .setReason("test shutdown")
                .setStartedAtMillis(randomNonNegativeLong())
                .setGracePeriod(shutdownType == SIGTERM ? randomTimeValue() : null)
                .build();

            final var state = ClusterState.builder(new ClusterName("_name"))
                .nodes(nodes)
                .metadata(
                    updateTasksCustomMetadata(Metadata.builder(), tasks).putCustom(
                        NodesShutdownMetadata.TYPE,
                        new NodesShutdownMetadata(Map.of(workerNode.getId(), shutdownMeta))
                    )
                )
                .build();

            // Task with automated reassignment on node shutdown
            PersistentTasksClusterService serviceWithOptIn = createService(
                clusterService,
                (params, candidateNodes, clusterState) -> randomNodeAssignment(candidateNodes),
                taskName,
                true
            );
            final var newState = serviceWithOptIn.reassignTasks(state);
            final var tasksInProgress = getPersistentTasks(newState);
            assertThat(tasksInProgress.tasks().size(), is(1));
            assertThat(tasksInProgress.getTask("_task_1"), notNullValue());
            assertThat(
                "opt-in task should have been reassigned to another node after " + shutdownType + " shutdown",
                tasksInProgress.getTask("_task_1").getExecutorNode(),
                anyOf(equalTo(masterNode.getId()), equalTo(targetNode.getId()))
            );

            // Task stays put until the node actually leaves the cluster
            PersistentTasksClusterService serviceWithoutOptIn = createService(
                clusterService,
                (params, candidateNodes, clusterState) -> randomNodeAssignment(candidateNodes),
                taskName,
                false
            );
            final var unchangedState = serviceWithoutOptIn.reassignTasks(state);
            final var unchangedTasks = getPersistentTasks(unchangedState);
            assertThat(unchangedTasks.tasks().size(), is(1));

            assertThat(unchangedTasks.getTask("_task_1"), notNullValue());
            assertThat(unchangedTasks.getTask("_task_1").getExecutorNode(), is("worker_node"));
        }
    }

    public void testReassignOnlyOnce() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        ClusterState initialState = initialState();
        ClusterState.Builder builder = ClusterState.builder(initialState);
        var tasks = tasksBuilder(getPersistentTasks(initialState));
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder(initialState.nodes());
        addTestNodes(nodes, randomIntBetween(1, 3));
        addTask(tasks, "assign_based_on_non_cluster_state_condition", null);
        Metadata.Builder metadata = updateTasksCustomMetadata(Metadata.builder(initialState.metadata()), tasks);
        ClusterState clusterState = builder.metadata(metadata).nodes(nodes).build();

        boolean shouldSimulateFailure = randomBoolean();
        ClusterService recheckTestClusterService = createStateUpdateClusterState(clusterState, shouldSimulateFailure, latch);
        PersistentTasksClusterService service = createService(
            recheckTestClusterService,
            (params, candidateNodes, currentState) -> assignBasedOnNonClusterStateCondition(candidateNodes)
        );
        verify(recheckTestClusterService, atLeastOnce()).getClusterSettings();
        verify(recheckTestClusterService, atLeastOnce()).addListener(any());
        Thread t1 = new Thread(service::reassignPersistentTasks);
        Thread t2 = new Thread(service::reassignPersistentTasks);
        try {
            t1.start();
            // Make sure we have at least one reassign check before we count down the latch
            assertBusy(
                () -> verify(recheckTestClusterService, atLeastOnce()).submitUnbatchedStateUpdateTask(
                    eq("reassign persistent tasks"),
                    any()
                )
            );
            t2.start();
        } finally {
            t2.join();
            latch.countDown();
            t1.join();
            service.reassignPersistentTasks();
        }
        // verify that our reassignment is possible again, here we have once from the previous reassignment in the `try` block
        // And one from the line above once the other threads have joined
        assertBusy(
            () -> verify(recheckTestClusterService, times(2)).submitUnbatchedStateUpdateTask(eq("reassign persistent tasks"), any())
        );
        verifyNoMoreInteractions(recheckTestClusterService);
    }

    private ClusterService createStateUpdateClusterState(ClusterState initialState, boolean shouldSimulateFailure) {
        return createStateUpdateClusterState(initialState, shouldSimulateFailure, null);
    }

    private ClusterService createStateUpdateClusterState(ClusterState initialState, boolean shouldSimulateFailure, CountDownLatch await) {
        AtomicBoolean testFailureNextTime = new AtomicBoolean(shouldSimulateFailure);
        AtomicReference<ClusterState> state = new AtomicReference<>(initialState);
        ClusterService recheckTestClusterService = mock(ClusterService.class);
        when(recheckTestClusterService.getClusterSettings()).thenReturn(clusterService.getClusterSettings());
        doAnswer(invocationOnMock -> state.get().getNodes().getLocalNode()).when(recheckTestClusterService).localNode();
        doAnswer(invocationOnMock -> state.get()).when(recheckTestClusterService).state();
        doAnswer(invocationOnMock -> {
            @SuppressWarnings("unchecked")
            ClusterStateUpdateTask task = (ClusterStateUpdateTask) invocationOnMock.getArguments()[1];
            ClusterState before = state.get();
            ClusterState after = task.execute(before);
            if (await != null) {
                await.await();
            }
            if (testFailureNextTime.compareAndSet(true, false)) {
                task.onFailure(new RuntimeException("foo"));
            } else {
                state.set(after);
                task.clusterStateProcessed(before, after);
            }
            return null;
        }).when(recheckTestClusterService).submitUnbatchedStateUpdateTask(anyString(), any(ClusterStateUpdateTask.class));

        return recheckTestClusterService;
    }

    private void addTestNodes(DiscoveryNodes.Builder nodes, int nonLocalNodesCount) {
        for (int i = 0; i < nonLocalNodesCount; i++) {
            nodes.add(DiscoveryNodeUtils.create("other_node_" + i));
        }
    }

    private ClusterState reassign(ClusterState clusterState) {
        PersistentTasksClusterService service = createService((params, candidateNodes, currentState) -> {
            TestParams testParams = (TestParams) params;
            switch (testParams.getTestParam()) {
                case "assign_me" -> {
                    logger.info(
                        "--> assigning task randomly from candidates [{}]",
                        candidateNodes.stream().map(DiscoveryNode::getId).collect(Collectors.joining(","))
                    );
                    Assignment assignment = randomNodeAssignment(candidateNodes);
                    logger.info("--> assigned task to {}", assignment);
                    return assignment;
                }
                case "dont_assign_me" -> {
                    logger.info("--> not assigning task");
                    return NO_NODE_FOUND;
                }
                case "fail_me_if_called" -> {
                    logger.info("--> failing test from task assignment");
                    fail("the decision decider shouldn't be called on this task");
                    return null;
                }
                case "assign_one" -> {
                    logger.info("--> assigning only a single task");
                    return assignOnlyOneTaskAtATime(candidateNodes, currentState);
                }
                case "assign_based_on_non_cluster_state_condition" -> {
                    logger.info("--> assigning based on non cluster state condition: {}", nonClusterStateCondition);
                    return assignBasedOnNonClusterStateCondition(candidateNodes);
                }
                default -> fail("unknown param " + testParams.getTestParam());
            }
            return NO_NODE_FOUND;
        });

        return service.reassignTasks(clusterState);
    }

    private Assignment assignOnlyOneTaskAtATime(Collection<DiscoveryNode> candidateNodes, ClusterState clusterState) {
        DiscoveryNodes nodes = clusterState.nodes();
        var tasksInProgress = getPersistentTasks(clusterState);
        if (tasksInProgress.findTasks(
            TestPersistentTasksExecutor.NAME,
            task -> "assign_one".equals(((TestParams) task.getParams()).getTestParam())
                && task.getExecutorNode() != null
                && nodes.nodeExists(task.getExecutorNode())
        ).isEmpty()) {
            return randomNodeAssignment(candidateNodes);
        } else {
            return new Assignment(null, Assignment.Reason.UNEXPECTED_PRE_9_7, "only one task can be assigned at a time");
        }
    }

    private Assignment assignBasedOnNonClusterStateCondition(Collection<DiscoveryNode> candidateNodes) {
        if (nonClusterStateCondition) {
            return randomNodeAssignment(candidateNodes);
        } else {
            return new Assignment(null, Assignment.Reason.UNEXPECTED_PRE_9_7, "non-cluster state condition prevents assignment");
        }
    }

    private Assignment randomNodeAssignment(Collection<DiscoveryNode> nodes) {
        if (nodes.isEmpty()) {
            return NO_NODE_FOUND;
        }
        return Optional.ofNullable(randomFrom(nodes))
            .map(node -> new Assignment(node.getId(), Assignment.Reason.ASSIGNED, "test assignment"))
            .orElse(NO_NODE_FOUND);
    }

    private String dumpEvent(ClusterChangedEvent event) {
        return "nodes_changed: "
            + event.nodesChanged()
            + " nodes_removed:"
            + event.nodesRemoved()
            + " routing_table_changed:"
            + event.routingTableChanged()
            + " tasks: "
            + getPersistentTasks(event.state());
    }

    private ClusterState significantChange(ClusterState clusterState) {
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        var tasks = getPersistentTasks(clusterState);
        if (tasks != null) {
            if (randomBoolean()) {
                for (PersistentTask<?> task : tasks.tasks()) {
                    if (task.isAssigned() && clusterState.nodes().nodeExists(task.getExecutorNode())) {
                        logger.info("removed node {}", task.getExecutorNode());
                        builder.nodes(DiscoveryNodes.builder(clusterState.nodes()).remove(task.getExecutorNode()));
                        return builder.build();
                    }
                }
            }
        }
        boolean tasksOrNodesChanged = false;
        // add a new unassigned task
        if (hasAssignableTasks(tasks, clusterState.nodes()) == false) {
            // we don't have any unassigned tasks - add some
            if (randomBoolean()) {
                logger.info("added random task");
                addRandomTask(builder, Metadata.builder(clusterState.metadata()), tasksBuilder(tasks), null);
                tasksOrNodesChanged = true;
            } else {
                logger.info("added unassignable task with custom assignment message");
                addRandomTask(
                    builder,
                    Metadata.builder(clusterState.metadata()),
                    tasksBuilder(tasks),
                    new Assignment(null, Assignment.Reason.UNEXPECTED_PRE_9_7, "change me"),
                    "never_assign"
                );
                tasksOrNodesChanged = true;
            }
        }
        // add a node if there are unassigned tasks
        if (clusterState.nodes().getNodes().isEmpty()) {
            logger.info("added random node");
            builder.nodes(DiscoveryNodes.builder(clusterState.nodes()).add(newNode(randomAlphaOfLength(10))));
            tasksOrNodesChanged = true;
        }

        if (tasksOrNodesChanged == false) {
            // change routing table to simulate a change
            logger.info("changed routing table");
            Metadata.Builder metadata = Metadata.builder(clusterState.metadata());
            RoutingTable.Builder routingTable = RoutingTable.builder(
                TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY,
                clusterState.routingTable()
            );
            changeRoutingTable(metadata, routingTable);
            builder.metadata(metadata).routingTable(routingTable.build());
        }
        return builder.build();
    }

    private PersistentTasks removeTasksWithChangingAssignment(PersistentTasks tasks) {
        if (tasks != null) {
            boolean changed = false;
            var tasksBuilder = tasksBuilder(tasks);
            for (PersistentTask<?> task : tasks.tasks()) {
                // Remove all unassigned tasks that cause changing assignments they might trigger a significant change
                if ("never_assign".equals(((TestParams) task.getParams()).getTestParam())
                    && "change me".equals(task.getAssignment().getExplanation())) {
                    logger.info("removed task with changing assignment {}", task.getId());
                    tasksBuilder.removeTask(task.getId());
                    changed = true;
                }
            }
            if (changed) {
                return tasksBuilder.build();
            }
        }
        return tasks;
    }

    private ClusterState insignificantChange(ClusterState clusterState) {
        ClusterState.Builder builder = ClusterState.builder(clusterState);
        var tasks = getPersistentTasks(clusterState);
        tasks = removeTasksWithChangingAssignment(tasks);
        var tasksBuilder = tasksBuilder(tasks);

        if (randomBoolean()) {
            if (hasAssignableTasks(tasks, clusterState.nodes()) == false) {
                // we don't have any unassigned tasks - adding a node or changing a routing table shouldn't affect anything
                if (randomBoolean()) {
                    logger.info("added random node");
                    builder.nodes(DiscoveryNodes.builder(clusterState.nodes()).add(newNode(randomAlphaOfLength(10))));
                }
                if (randomBoolean()) {
                    logger.info("added random unassignable task");
                    addRandomTask(builder, Metadata.builder(clusterState.metadata()), tasksBuilder, NO_NODE_FOUND, "never_assign");
                    return builder.build();
                }
                logger.info("changed routing table");
                Metadata.Builder metadata = Metadata.builder(clusterState.metadata());
                updateTasksCustomMetadata(metadata, tasksBuilder);
                RoutingTable.Builder routingTable = RoutingTable.builder(
                    TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY,
                    clusterState.routingTable()
                );
                changeRoutingTable(metadata, routingTable);
                builder.metadata(metadata).routingTable(routingTable.build());
                return builder.build();
            }
        }
        if (randomBoolean()) {
            // remove a node that doesn't have any tasks assigned to it and it's not the master node
            for (DiscoveryNode node : clusterState.nodes()) {
                if (hasTasksAssignedTo(tasks, node.getId()) == false && "this_node".equals(node.getId()) == false) {
                    logger.info("removed unassigned node {}", node.getId());
                    return builder.nodes(DiscoveryNodes.builder(clusterState.nodes()).remove(node.getId())).build();
                }
            }
        }

        if (randomBoolean()) {
            // clear the task
            if (randomBoolean()) {
                logger.info("removed all tasks");
                Metadata.Builder metadata = updateTasksCustomMetadata(
                    Metadata.builder(clusterState.metadata()),
                    scope == PersistentTasksExecutor.Scope.CLUSTER
                        ? ClusterPersistentTasksCustomMetadata.builder()
                        : PersistentTasksCustomMetadata.builder()
                );
                return builder.metadata(metadata).build();
            } else {
                logger.info("set task custom to null");
                Metadata.Builder metadata;
                if (scope == PersistentTasksExecutor.Scope.CLUSTER) {
                    metadata = Metadata.builder(clusterState.metadata()).removeCustom(ClusterPersistentTasksCustomMetadata.TYPE);
                } else {
                    metadata = Metadata.builder(clusterState.metadata())
                        .put(
                            ProjectMetadata.builder(clusterState.metadata().getProject()).removeCustom(PersistentTasksCustomMetadata.TYPE)
                        );
                }
                return builder.metadata(metadata).build();
            }
        }
        logger.info("removed all unassigned tasks and changed routing table");
        if (tasks != null) {
            for (PersistentTask<?> task : tasks.tasks()) {
                if (task.getExecutorNode() == null || "never_assign".equals(((TestParams) task.getParams()).getTestParam())) {
                    tasksBuilder.removeTask(task.getId());
                }
            }
        }
        // Just add a random index - that shouldn't change anything
        IndexMetadata indexMetadata = IndexMetadata.builder(randomAlphaOfLength(10))
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersionUtils.randomVersion()))
            .numberOfShards(1)
            .numberOfReplicas(1)
            .build();
        Metadata.Builder metadata = updateTasksCustomMetadata(
            Metadata.builder(clusterState.metadata()).put(indexMetadata, false),
            tasksBuilder
        );
        return builder.metadata(metadata).build();
    }

    private boolean hasAssignableTasks(PersistentTasks tasks, DiscoveryNodes discoveryNodes) {
        if (tasks == null || tasks.tasks().isEmpty()) {
            return false;
        }
        return tasks.tasks().stream().anyMatch(task -> {
            if (task.getExecutorNode() == null || discoveryNodes.nodeExists(task.getExecutorNode())) {
                return "never_assign".equals(((TestParams) task.getParams()).getTestParam()) == false;
            }
            return false;
        });
    }

    private boolean hasTasksAssignedTo(PersistentTasks tasks, String nodeId) {
        return tasks != null && tasks.tasks().stream().anyMatch(task -> nodeId.equals(task.getExecutorNode())) == false;
    }

    private ClusterState.Builder addRandomTask(
        ClusterState.Builder clusterStateBuilder,
        Metadata.Builder metadata,
        PersistentTasks.Builder<?> tasks,
        String node
    ) {
        return addRandomTask(
            clusterStateBuilder,
            metadata,
            tasks,
            new Assignment(node, node != null ? Assignment.Reason.ASSIGNED : Assignment.Reason.UNEXPECTED_PRE_9_7, randomAlphaOfLength(10)),
            randomAlphaOfLength(10)
        );
    }

    private ClusterState.Builder addRandomTask(
        ClusterState.Builder clusterStateBuilder,
        Metadata.Builder metadata,
        PersistentTasks.Builder<?> tasks,
        Assignment assignment,
        String param
    ) {
        final var persistentTasks = tasks.addTask(UUIDs.base64UUID(), TestPersistentTasksExecutor.NAME, new TestParams(param), assignment)
            .build();
        if (scope == PersistentTasksExecutor.Scope.CLUSTER) {
            metadata.putCustom(ClusterPersistentTasksCustomMetadata.TYPE, (ClusterPersistentTasksCustomMetadata) persistentTasks);
        } else {
            metadata.putCustom(PersistentTasksCustomMetadata.TYPE, (PersistentTasksCustomMetadata) persistentTasks);
        }
        return clusterStateBuilder.metadata(metadata);
    }

    private String addTask(PersistentTasks.Builder<?> tasks, String param, String node) {
        String id = UUIDs.base64UUID();
        tasks.addTask(
            id,
            TestPersistentTasksExecutor.NAME,
            new TestParams(param),
            new Assignment(node, node != null ? Assignment.Reason.ASSIGNED : Assignment.Reason.UNEXPECTED_PRE_9_7, "explanation: " + param)
        );
        return id;
    }

    private DiscoveryNode newNode(String nodeId) {
        return DiscoveryNodeUtils.builder(nodeId).roles(Set.of(DiscoveryNodeRole.MASTER_ROLE, DiscoveryNodeRole.DATA_ROLE)).build();
    }

    private ClusterState initialState() {
        Metadata.Builder metadata = Metadata.builder();
        RoutingTable.Builder routingTable = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);
        int randomIndices = randomIntBetween(0, 5);
        for (int i = 0; i < randomIndices; i++) {
            changeRoutingTable(metadata, routingTable);
        }

        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        nodes.add(DiscoveryNodeUtils.create("this_node"));
        nodes.localNodeId("this_node");
        nodes.masterNodeId("this_node");

        return ClusterState.builder(ClusterName.DEFAULT).nodes(nodes).metadata(metadata).routingTable(routingTable.build()).build();
    }

    private void changeRoutingTable(Metadata.Builder metadata, RoutingTable.Builder routingTable) {
        IndexMetadata indexMetadata = IndexMetadata.builder(randomAlphaOfLength(10))
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersionUtils.randomVersion()))
            .numberOfShards(1)
            .numberOfReplicas(1)
            .build();
        metadata.put(indexMetadata, false);
        routingTable.addAsNew(indexMetadata);
    }

    private PersistentTasks getPersistentTasks(ClusterState clusterState) {
        if (scope == PersistentTasksExecutor.Scope.CLUSTER) {
            return ClusterPersistentTasksCustomMetadata.get(clusterState.metadata());
        } else {
            return PersistentTasksCustomMetadata.get(clusterState.metadata().getProject());
        }
    }

    private Metadata.Builder updateTasksCustomMetadata(Metadata.Builder metadata, PersistentTasks.Builder<?> tasksBuilder) {
        if (scope == PersistentTasksExecutor.Scope.CLUSTER) {
            metadata.putCustom(ClusterPersistentTasksCustomMetadata.TYPE, (ClusterPersistentTasksCustomMetadata) tasksBuilder.build());
        } else {
            metadata.putCustom(PersistentTasksCustomMetadata.TYPE, (PersistentTasksCustomMetadata) tasksBuilder.build());
        }
        return metadata;
    }

    private PersistentTasks.Builder<?> tasksBuilder(PersistentTasks tasks) {
        if (tasks == null) {
            return scope == PersistentTasksExecutor.Scope.CLUSTER
                ? ClusterPersistentTasksCustomMetadata.builder()
                : PersistentTasksCustomMetadata.builder();
        } else {
            return tasks.toBuilder();
        }
    }

    /** Creates a PersistentTasksClusterService with a single PersistentTasksExecutor implemented by a TriFunction **/
    private <P extends PersistentTaskParams> PersistentTasksClusterService createService(
        final TriFunction<P, Collection<DiscoveryNode>, ClusterState, Assignment> fn
    ) {
        return createService(clusterService, fn, TestPersistentTasksExecutor.NAME, false);
    }

    private <P extends PersistentTaskParams> PersistentTasksClusterService createService(
        ClusterService clusterService,
        final TriFunction<P, Collection<DiscoveryNode>, ClusterState, Assignment> fn
    ) {
        return createService(clusterService, fn, TestPersistentTasksExecutor.NAME, false);
    }

    private <P extends PersistentTaskParams> PersistentTasksClusterService createService(
        ClusterService clusterService,
        final TriFunction<P, Collection<DiscoveryNode>, ClusterState, Assignment> fn,
        final String singletonTaskName,
        final boolean automatedTaskReassignmentOnNodeShutdown
    ) {
        PersistentTasksExecutorRegistry registry = new PersistentTasksExecutorRegistry(
            singleton(new PersistentTasksExecutor<P>(singletonTaskName, null) {
                @Override
                public Scope scope() {
                    return scope;
                }

                @Override
                public boolean automaticReassignmentOnShutdown() {
                    return automatedTaskReassignmentOnNodeShutdown;
                }

                @Override
                protected Assignment doGetAssignment(
                    P params,
                    Collection<DiscoveryNode> candidateNodes,
                    ClusterState clusterState,
                    ProjectId projectId
                ) {
                    return fn.apply(params, candidateNodes, clusterState);
                }

                @Override
                protected void nodeOperation(AllocatedPersistentTask task, P params, PersistentTaskState state) {
                    throw new UnsupportedOperationException();
                }
            })
        );
        return new PersistentTasksClusterService(Settings.EMPTY, registry, clusterService, threadPool);
    }
}
