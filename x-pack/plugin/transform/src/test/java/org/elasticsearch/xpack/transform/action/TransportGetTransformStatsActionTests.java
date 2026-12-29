/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.transform.action;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.health.HealthStatus;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.indexing.IndexerState;
import org.elasticsearch.xpack.core.transform.TransformConfigVersion;
import org.elasticsearch.xpack.core.transform.TransformField;
import org.elasticsearch.xpack.core.transform.transforms.AuthorizationState;
import org.elasticsearch.xpack.core.transform.transforms.TransformCheckpointStats;
import org.elasticsearch.xpack.core.transform.transforms.TransformCheckpointingInfo;
import org.elasticsearch.xpack.core.transform.transforms.TransformHealth;
import org.elasticsearch.xpack.core.transform.transforms.TransformIndexerStats;
import org.elasticsearch.xpack.core.transform.transforms.TransformIndexerStatsTests;
import org.elasticsearch.xpack.core.transform.transforms.TransformState;
import org.elasticsearch.xpack.core.transform.transforms.TransformStats;
import org.elasticsearch.xpack.core.transform.transforms.TransformTaskParams;
import org.elasticsearch.xpack.core.transform.transforms.TransformTaskState;
import org.elasticsearch.xpack.transform.transforms.TransformContext;
import org.elasticsearch.xpack.transform.transforms.TransformHealthChecker;
import org.elasticsearch.xpack.transform.transforms.TransformTask;

import java.time.Instant;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TransportGetTransformStatsActionTests extends ESTestCase {

    private static final TransformCheckpointingInfo CHECKPOINTING_INFO = new TransformCheckpointingInfo(
        new TransformCheckpointStats(1, null, null, 1, 1),
        new TransformCheckpointStats(2, null, null, 2, 5),
        2,
        Instant.now(),
        Instant.now()
    );
    private final TransformTask task = mock(TransformTask.class);

    public void testDeriveStatsStopped() {
        String transformId = "transform-with-stats";
        String reason = null;
        TransformIndexerStats stats = TransformIndexerStatsTests.randomStats();
        TransformState stoppedState = new TransformState(
            TransformTaskState.STOPPED,
            IndexerState.STOPPED,
            null,
            0,
            reason,
            null,
            null,
            true,
            null
        );
        withIdStateAndStats(transformId, stoppedState, stats);
        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, null),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.STOPPED,
                    reason,
                    null,
                    stats,
                    TransformCheckpointingInfo.EMPTY,
                    TransformHealth.GREEN
                )
            )
        );
        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, CHECKPOINTING_INFO),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.STOPPED,
                    reason,
                    null,
                    stats,
                    CHECKPOINTING_INFO,
                    TransformHealth.GREEN
                )
            )
        );

        reason = "foo";
        stoppedState = new TransformState(TransformTaskState.STOPPED, IndexerState.STOPPED, null, 0, reason, null, null, true, null);
        withIdStateAndStats(transformId, stoppedState, stats);

        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, null),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.STOPPED,
                    reason,
                    null,
                    stats,
                    TransformCheckpointingInfo.EMPTY,
                    TransformHealth.GREEN
                )
            )
        );
        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, CHECKPOINTING_INFO),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.STOPPED,
                    reason,
                    null,
                    stats,
                    CHECKPOINTING_INFO,
                    TransformHealth.GREEN
                )
            )
        );
    }

    public void testDeriveStatsStoppedWithAuthStateGreen() {
        testDeriveStatsStoppedWithAuthState(null, AuthorizationState.green(), TransformCheckpointingInfo.EMPTY, TransformHealth.GREEN);
        testDeriveStatsStoppedWithAuthState(CHECKPOINTING_INFO, AuthorizationState.green(), CHECKPOINTING_INFO, TransformHealth.GREEN);
    }

    public void testDeriveStatsStoppedWithAuthStateRed() {
        AuthorizationState redAuthState = AuthorizationState.red(new ElasticsearchSecurityException("missing privileges"));
        TransformHealth expectedHealth = new TransformHealth(
            HealthStatus.RED,
            List.of(TransformHealthChecker.IssueType.PRIVILEGES_CHECK_FAILED.newIssue("missing privileges", 1, null))
        );
        testDeriveStatsStoppedWithAuthState(null, redAuthState, TransformCheckpointingInfo.EMPTY, expectedHealth);
        testDeriveStatsStoppedWithAuthState(CHECKPOINTING_INFO, redAuthState, CHECKPOINTING_INFO, expectedHealth);
    }

    private void testDeriveStatsStoppedWithAuthState(
        TransformCheckpointingInfo info,
        AuthorizationState authState,
        TransformCheckpointingInfo expectedInfo,
        TransformHealth expectedHealth
    ) {
        String transformId = "transform-with-auth-state";
        TransformIndexerStats stats = TransformIndexerStatsTests.randomStats();
        TransformState stoppedState = new TransformState(
            TransformTaskState.STOPPED,
            IndexerState.STOPPED,
            null,
            0,
            null,
            null,
            null,
            true,
            authState
        );
        withIdStateAndStats(transformId, stoppedState, stats);

        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, info),
            equalTo(new TransformStats(transformId, TransformStats.State.STOPPED, null, null, stats, expectedInfo, expectedHealth))
        );
    }

    public void testDeriveStatsFailed() {
        String transformId = "transform-with-stats";
        String reason = null;
        TransformHealth expectedHealth = new TransformHealth(
            HealthStatus.RED,
            List.of(TransformHealthChecker.IssueType.TRANSFORM_TASK_FAILED.newIssue(null, 1, null))
        );

        TransformIndexerStats stats = TransformIndexerStatsTests.randomStats();
        TransformState failedState = new TransformState(
            TransformTaskState.FAILED,
            IndexerState.STOPPED,
            null,
            0,
            reason,
            null,
            null,
            true,
            null
        );
        withIdStateAndStats(transformId, failedState, stats);
        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, null),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.FAILED,
                    reason,
                    null,
                    stats,
                    TransformCheckpointingInfo.EMPTY,
                    expectedHealth
                )
            )
        );
        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, CHECKPOINTING_INFO),
            equalTo(new TransformStats(transformId, TransformStats.State.FAILED, reason, null, stats, CHECKPOINTING_INFO, expectedHealth))
        );

        reason = "the task is failed";
        expectedHealth = new TransformHealth(
            HealthStatus.RED,
            List.of(TransformHealthChecker.IssueType.TRANSFORM_TASK_FAILED.newIssue(reason, 1, null))
        );
        failedState = new TransformState(TransformTaskState.FAILED, IndexerState.STOPPED, null, 0, reason, null, null, true, null);
        withIdStateAndStats(transformId, failedState, stats);

        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, null),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.FAILED,
                    reason,
                    null,
                    stats,
                    TransformCheckpointingInfo.EMPTY,
                    expectedHealth
                )
            )
        );
        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, CHECKPOINTING_INFO),
            equalTo(new TransformStats(transformId, TransformStats.State.FAILED, reason, null, stats, CHECKPOINTING_INFO, expectedHealth))
        );
    }

    public void testDeriveStats() {
        String transformId = "transform-with-stats";
        String reason = null;
        TransformIndexerStats stats = TransformIndexerStatsTests.randomStats();
        TransformState runningState = new TransformState(
            TransformTaskState.STARTED,
            IndexerState.INDEXING,
            null,
            0,
            reason,
            null,
            null,
            true,
            null
        );
        withIdStateAndStats(transformId, runningState, stats);

        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, null),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.STOPPING,
                    "transform is set to stop at the next checkpoint",
                    null,
                    stats,
                    TransformCheckpointingInfo.EMPTY,
                    TransformHealth.GREEN
                )
            )
        );
        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, CHECKPOINTING_INFO),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.STOPPING,
                    "transform is set to stop at the next checkpoint",
                    null,
                    stats,
                    CHECKPOINTING_INFO,
                    TransformHealth.GREEN
                )
            )
        );

        reason = "foo";
        runningState = new TransformState(TransformTaskState.STARTED, IndexerState.INDEXING, null, 0, reason, null, null, true, null);
        withIdStateAndStats(transformId, runningState, stats);

        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, null),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.STOPPING,
                    reason,
                    null,
                    stats,
                    TransformCheckpointingInfo.EMPTY,
                    TransformHealth.GREEN
                )
            )
        );
        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, CHECKPOINTING_INFO),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.STOPPING,
                    reason,
                    null,
                    stats,
                    CHECKPOINTING_INFO,
                    TransformHealth.GREEN
                )
            )
        );

        // Stop at next checkpoint is false.
        runningState = new TransformState(TransformTaskState.STARTED, IndexerState.INDEXING, null, 0, reason, null, null, false, null);
        withIdStateAndStats(transformId, runningState, stats);

        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, null),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.INDEXING,
                    reason,
                    null,
                    stats,
                    TransformCheckpointingInfo.EMPTY,
                    TransformHealth.GREEN
                )
            )
        );
        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, CHECKPOINTING_INFO),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.INDEXING,
                    reason,
                    null,
                    stats,
                    CHECKPOINTING_INFO,
                    TransformHealth.GREEN
                )
            )
        );
    }

    public void testDeriveStatsWithIndexBlock() {
        String transformId = "transform-with-stats";
        String reason = "transform is paused while destination index is blocked";
        TransformIndexerStats stats = TransformIndexerStatsTests.randomStats();
        TransformState runningState = new TransformState(
            TransformTaskState.STARTED,
            IndexerState.STARTED,
            null,
            0,
            null,
            null,
            null,
            false,
            null
        );

        var context = new TransformContext(TransformTaskState.STARTED, "", 0, mock());
        context.setIsWaitingForIndexToUnblock(true);
        var task = mock(TransformTask.class);
        when(task.getContext()).thenReturn(context);
        when(task.getTransformId()).thenReturn(transformId);
        when(task.getState()).thenReturn(runningState);
        when(task.getStats()).thenReturn(stats);

        assertThat(
            TransportGetTransformStatsAction.deriveStats(task, null),
            equalTo(
                new TransformStats(
                    transformId,
                    TransformStats.State.WAITING,
                    reason,
                    null,
                    stats,
                    TransformCheckpointingInfo.EMPTY,
                    TransformHealth.GREEN
                )
            )
        );
    }

    public void testSetNodeAttributes() {
        DiscoveryNode node = DiscoveryNodeUtils.create("node-1");
        TransformStats stats = TransformStats.initialStats("transform-1");

        TransportGetTransformStatsAction.setNodeAttributes(
            stats,
            tasks(
                "transform-1",
                new PersistentTasksCustomMetadata.Assignment(
                    node.getId(),
                    PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                    "test assignment"
                )
            ),
            clusterState(node)
        );

        assertThat(stats.getNode().getId(), equalTo(node.getId()));
    }

    public void testSetNodeAttributesWhenTaskIsNotAssigned() {
        // A node can still have a task, and report its stats, for a transform that is not assigned in the cluster state, for example
        // when it is being reassigned. The stats are returned without a node.
        TransformStats stats = TransformStats.initialStats("transform-1");

        TransportGetTransformStatsAction.setNodeAttributes(
            stats,
            tasks("transform-1", PersistentTasksCustomMetadata.INITIAL_ASSIGNMENT),
            clusterState(DiscoveryNodeUtils.create("node-1"), DiscoveryNodeUtils.create("node-2"))
        );

        assertNull(stats.getNode());
    }

    public void testSetNodeAttributesWhenAssignedNodeIsNotInClusterState() {
        // The node the task is assigned to has left the cluster, and the task has not been reassigned yet
        TransformStats stats = TransformStats.initialStats("transform-1");

        TransportGetTransformStatsAction.setNodeAttributes(
            stats,
            tasks(
                "transform-1",
                new PersistentTasksCustomMetadata.Assignment(
                    "node-that-left",
                    PersistentTasksCustomMetadata.Assignment.Reason.ASSIGNED,
                    "test assignment"
                )
            ),
            clusterState(DiscoveryNodeUtils.create("node-1"))
        );

        assertNull(stats.getNode());
    }

    private static PersistentTasksCustomMetadata tasks(String transformId, PersistentTasksCustomMetadata.Assignment assignment) {
        return PersistentTasksCustomMetadata.builder()
            .addTask(
                transformId,
                TransformField.TASK_NAME,
                new TransformTaskParams(transformId, TransformConfigVersion.CURRENT, null, false),
                assignment
            )
            .build();
    }

    private static ClusterState clusterState(DiscoveryNode... nodes) {
        DiscoveryNodes.Builder nodesBuilder = DiscoveryNodes.builder();
        for (DiscoveryNode node : nodes) {
            nodesBuilder.add(node);
        }
        return ClusterState.builder(new ClusterName("test")).nodes(nodesBuilder).build();
    }

    private void withIdStateAndStats(String transformId, TransformState state, TransformIndexerStats stats) {
        when(task.getTransformId()).thenReturn(transformId);
        when(task.getState()).thenReturn(state);
        when(task.getStats()).thenReturn(stats);
        when(task.getContext()).thenReturn(new TransformContext(TransformTaskState.STARTED, "", 0, mock(TransformContext.Listener.class)));
    }
}
