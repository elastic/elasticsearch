/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.transform.transforms;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.NotMasterException;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.discovery.MasterNotDiscoveredException;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata.Assignment;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.indexing.IndexerState;
import org.elasticsearch.xpack.core.security.cloud.PersistedCloudCredential;
import org.elasticsearch.xpack.core.transform.TransformConfigVersion;
import org.elasticsearch.xpack.core.transform.action.StartTransformAction;
import org.elasticsearch.xpack.core.transform.transforms.AuthorizationState;
import org.elasticsearch.xpack.core.transform.transforms.SettingsConfig;
import org.elasticsearch.xpack.core.transform.transforms.TransformConfig;
import org.elasticsearch.xpack.core.transform.transforms.TransformConfigTests;
import org.elasticsearch.xpack.core.transform.transforms.TransformState;
import org.elasticsearch.xpack.core.transform.transforms.TransformStoredDoc;
import org.elasticsearch.xpack.core.transform.transforms.TransformTaskParams;
import org.elasticsearch.xpack.core.transform.transforms.TransformTaskState;
import org.elasticsearch.xpack.core.transform.transforms.persistence.TransformInternalIndexConstants;
import org.elasticsearch.xpack.transform.DefaultTransformExtension;
import org.elasticsearch.xpack.transform.Transform;
import org.elasticsearch.xpack.transform.TransformConfigAutoMigration;
import org.elasticsearch.xpack.transform.TransformNode;
import org.elasticsearch.xpack.transform.TransformServices;
import org.elasticsearch.xpack.transform.action.TransformCloudCredentialManager;
import org.elasticsearch.xpack.transform.checkpoint.TransformCheckpointService;
import org.elasticsearch.xpack.transform.notifications.TransformAuditor;
import org.elasticsearch.xpack.transform.persistence.InMemoryTransformConfigManager;
import org.elasticsearch.xpack.transform.persistence.SeqNoPrimaryTermAndIndex;
import org.elasticsearch.xpack.transform.persistence.TransformConfigManager;
import org.elasticsearch.xpack.transform.persistence.TransformInternalIndexTests;
import org.elasticsearch.xpack.transform.telemetry.TransformMeterRegistry;
import org.elasticsearch.xpack.transform.transforms.scheduling.TransformScheduler;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.core.common.notifications.Level.INFO;
import static org.elasticsearch.xpack.core.common.notifications.Level.WARNING;
import static org.elasticsearch.xpack.core.security.cloud.CloudCredentialTestUtils.randomPersistedCloudCredential;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.assertArg;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TransformPersistentTasksExecutorTests extends ESTestCase {
    private static ThreadPool threadPool;
    private TransformConfigAutoMigration autoMigration;
    private ProjectId projectId;

    @BeforeClass
    public static void setUpThreadPool() {
        threadPool = new TestThreadPool(TransformPersistentTasksExecutorTests.class.getSimpleName()) {
            @Override
            public ExecutorService executor(String name) {
                return EsExecutors.DIRECT_EXECUTOR_SERVICE;
            }

            @Override
            public ScheduledCancellable schedule(Runnable command, TimeValue delay, Executor name) {
                command.run();
                return null;
            }
        };
    }

    @AfterClass
    public static void tearDownThreadPool() {
        terminate(threadPool);
    }

    @Before
    public void initAutoMigrationMock() throws Exception {
        autoMigration = mock();
        doAnswer(ans -> {
            ActionListener<?> listener = ans.getArgument(1);
            listener.onResponse(ans.getArgument(0));
            return null;
        }).when(autoMigration).migrateAndSave(any(), any());
        projectId = randomUniqueProjectId();
    }

    public void testNodeVersionAssignment() {
        DiscoveryNodes.Builder nodes = buildNodes(false, true, true, true, true);
        ClusterState cs = buildClusterState(nodes);
        TransformPersistentTasksExecutor executor = buildTaskExecutor();

        assertThat(
            executor.getAssignment(
                new TransformTaskParams("new-task-id", TransformConfigVersion.CURRENT, null, true),
                cs.nodes().getAllNodes(),
                cs,
                projectId
            ).getExecutorNode(),
            equalTo("current-data-node-with-1-tasks")
        );
        assertThat(
            executor.getAssignment(
                new TransformTaskParams("new-task-id", TransformConfigVersion.CURRENT, null, false),
                cs.nodes().getAllNodes(),
                cs,
                projectId
            ).getExecutorNode(),
            equalTo("current-data-node-with-0-tasks-transform-remote-disabled")
        );
        assertThat(
            executor.getAssignment(
                new TransformTaskParams("new-old-task-id", TransformConfigVersion.V_7_7_0, null, true),
                cs.nodes().getAllNodes(),
                cs,
                projectId
            ).getExecutorNode(),
            equalTo("past-data-node-1")
        );
    }

    public void testNodeAssignmentProblems() {
        // no nodes
        ClusterState cs = buildClusterState(DiscoveryNodes.builder());
        TransformPersistentTasksExecutor executor = buildTaskExecutor();

        Assignment assignment = executor.getAssignment(
            new TransformTaskParams("new-task-id", TransformConfigVersion.CURRENT, null, false),
            List.of(),
            cs,
            projectId
        );
        assertNull(assignment.getExecutorNode());
        assertThat(
            assignment.getExplanation(),
            equalTo(
                "Not starting transform [new-task-id], reasons [cluster-uuid:No Discovery Nodes found in cluster state."
                    + " Check cluster health and troubleshoot missing Discovery Nodes.]"
            )
        );

        // no data nodes, but the cluster state is empty
        DiscoveryNodes.Builder nodes = buildNodes(false, false, false, false, true);
        cs = buildClusterState(nodes);
        executor = buildTaskExecutor();

        assignment = executor.getAssignment(
            new TransformTaskParams("new-task-id", TransformConfigVersion.CURRENT, null, false),
            List.of(),
            cs,
            projectId
        );
        assertNull(assignment.getExecutorNode());
        assertThat(
            assignment.getExplanation(),
            equalTo("Not starting transform [new-task-id], reasons [current-data-node-with-transform-disabled:not a transform node]")
        );

        // no data nodes
        nodes = buildNodes(false, false, false, false, true);
        cs = buildClusterState(nodes);
        executor = buildTaskExecutor();

        assignment = executor.getAssignment(
            new TransformTaskParams("new-task-id", TransformConfigVersion.CURRENT, null, false),
            cs.nodes().getAllNodes(),
            cs,
            projectId
        );
        assertNull(assignment.getExecutorNode());
        assertThat(
            assignment.getExplanation(),
            equalTo("Not starting transform [new-task-id], reasons [current-data-node-with-transform-disabled:not a transform node]")
        );

        // dedicated transform node
        nodes = buildNodes(true, false, false, false, true);
        cs = buildClusterState(nodes);
        executor = buildTaskExecutor();

        assignment = executor.getAssignment(
            new TransformTaskParams("new-task-id", TransformConfigVersion.CURRENT, null, false),
            cs.nodes().getAllNodes(),
            cs,
            projectId
        );
        assertNotNull(assignment.getExecutorNode());
        assertThat(assignment.getExecutorNode(), equalTo("dedicated-transform-node"));

        // only an old node
        nodes = buildNodes(false, true, false, false, true);
        cs = buildClusterState(nodes);
        executor = buildTaskExecutor();

        assignment = executor.getAssignment(
            new TransformTaskParams("new-task-id", TransformConfigVersion.V_8_0_0, null, false),
            cs.nodes().getAllNodes(),
            cs,
            projectId
        );
        assertNull(assignment.getExecutorNode());
        assertThat(
            assignment.getExplanation(),
            equalTo(
                "Not starting transform [new-task-id], reasons ["
                    + "current-data-node-with-transform-disabled:not a transform node"
                    + "|"
                    + "past-data-node-1:node supports transform config version: 7.7.0 but transform requires at least 8.0.0"
                    + "]"
            )
        );

        assignment = executor.getAssignment(
            new TransformTaskParams("new-task-id", TransformConfigVersion.V_7_5_0, null, false),
            cs.nodes().getAllNodes(),
            cs,
            projectId
        );
        assertNotNull(assignment.getExecutorNode());
        assertThat(assignment.getExecutorNode(), equalTo("past-data-node-1"));

        // no remote
        nodes = buildNodes(false, false, false, true, false);
        cs = buildClusterState(nodes);
        executor = buildTaskExecutor();

        assignment = executor.getAssignment(
            new TransformTaskParams("new-task-id", TransformConfigVersion.V_7_5_0, null, true),
            cs.nodes().getAllNodes(),
            cs,
            projectId
        );
        assertNull(assignment.getExecutorNode());
        assertThat(
            assignment.getExplanation(),
            equalTo(
                "Not starting transform [new-task-id], reasons ["
                    + "current-data-node-with-0-tasks-transform-remote-disabled:"
                    + "transform requires a remote connection but the node does not have the remote_cluster_client role"
                    + "]"
            )
        );

        assignment = executor.getAssignment(
            new TransformTaskParams("new-task-id", TransformConfigVersion.CURRENT, null, false),
            cs.nodes().getAllNodes(),
            cs,
            projectId
        );
        assertNotNull(assignment.getExecutorNode());
        assertThat(assignment.getExecutorNode(), equalTo("current-data-node-with-0-tasks-transform-remote-disabled"));

        // no remote and disabled
        nodes = buildNodes(false, false, false, true, true);
        cs = buildClusterState(nodes);
        executor = buildTaskExecutor();

        assignment = executor.getAssignment(
            new TransformTaskParams("new-task-id", TransformConfigVersion.V_7_5_0, null, true),
            cs.nodes().getAllNodes(),
            cs,
            projectId
        );
        assertNull(assignment.getExecutorNode());
        assertThat(
            assignment.getExplanation(),
            equalTo(
                "Not starting transform [new-task-id], reasons ["
                    + "current-data-node-with-0-tasks-transform-remote-disabled:"
                    + "transform requires a remote connection but the node does not have the remote_cluster_client role"
                    + "|"
                    + "current-data-node-with-transform-disabled:not a transform node"
                    + "]"
            )
        );
        // old node, we do not know if remote is enabled
        nodes = buildNodes(false, true, false, true, false);
        cs = buildClusterState(nodes);
        executor = buildTaskExecutor();

        assignment = executor.getAssignment(
            new TransformTaskParams("new-task-id", TransformConfigVersion.V_7_5_0, null, true),
            cs.nodes().getAllNodes(),
            cs,
            projectId
        );
        assertNotNull(assignment.getExecutorNode());
        assertThat(assignment.getExecutorNode(), equalTo("past-data-node-1"));
    }

    public void testVerifyIndicesPrimaryShardsAreActive() {
        Metadata.Builder metadata = metadataWithProject();
        RoutingTable.Builder routingTable = RoutingTable.builder();
        addIndices(metadata, routingTable);

        ClusterState.Builder csBuilder = ClusterState.builder(new ClusterName("_name"));
        csBuilder.putRoutingTable(projectId, routingTable.build());
        csBuilder.metadata(metadata);

        ClusterState cs = csBuilder.build();
        assertEquals(0, TransformPersistentTasksExecutor.verifyIndicesPrimaryShardsAreActive(cs, indexNameExpressionResolver()).size());

        metadata = Metadata.builder(cs.metadata());
        routingTable = new RoutingTable.Builder(cs.routingTable(projectId));
        String indexToRemove = TransformInternalIndexConstants.LATEST_INDEX_NAME;
        if (randomBoolean()) {
            routingTable.remove(indexToRemove);
        } else {
            Index index = new Index(indexToRemove, "_uuid");
            ShardId shardId = new ShardId(index, 0);
            ShardRouting shardRouting = ShardRouting.newUnassigned(
                shardId,
                true,
                RecoverySource.EmptyStoreRecoverySource.INSTANCE,
                new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, ""),
                ShardRouting.Role.DEFAULT,
                RecoveryPriority.UNASSIGNED_NEW_PRIMARY
            );
            shardRouting = shardRouting.initialize("node_id", null, 0L);
            routingTable.add(
                IndexRoutingTable.builder(index).addIndexShard(IndexShardRoutingTable.builder(shardId).addShard(shardRouting))
            );
        }

        csBuilder = ClusterState.builder(cs);
        csBuilder.putRoutingTable(projectId, routingTable.build());
        csBuilder.metadata(metadata);
        List<String> result = TransformPersistentTasksExecutor.verifyIndicesPrimaryShardsAreActive(
            csBuilder.build(),
            indexNameExpressionResolver()
        );
        assertEquals(1, result.size());
        assertEquals(indexToRemove, result.get(0));
    }

    public void testNodeOperation() {
        var transformsConfigManager = new InMemoryTransformConfigManager();
        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, Settings.EMPTY, TimeValue.ZERO);
        var taskExecutor = buildTaskExecutor(transformServices(transformsConfigManager, transformScheduler));

        var transformId = "testNodeOperation";
        var params = taskParams(transformId);

        putTransformConfiguration(transformsConfigManager, transformId);
        var task = mockTransformTask();
        taskExecutor.nodeOperation(task, params, mock());

        verify(task).start(isNull(), any());
    }

    private void putTransformConfiguration(TransformConfigManager configManager, String transformId) {
        putTransformConfiguration(configManager, transformId, null);
    }

    private void putTransformConfiguration(TransformConfigManager configManager, String transformId, String credentialId) {
        var base = TransformConfigTests.randomTransformConfig(transformId, TimeValue.timeValueMillis(1), TransformConfigVersion.CURRENT);
        var config = credentialId == null ? base : new TransformConfig.Builder(base).setCredentialId(credentialId).build();
        configManager.putTransformConfiguration(config, ActionListener.<Boolean>noop().delegateResponse((l, e) -> fail(e)));
    }

    public void testNodeOperationStartupRetryWithGetConfigFailure() throws Exception {
        var failFirstCall = new AtomicBoolean(true);
        var transformsConfigManager = new InMemoryTransformConfigManager() {
            @Override
            public void getTransformConfiguration(String transformId, ActionListener<TransformConfig> resultListener) {
                if (failFirstCall.compareAndSet(true, false)) {
                    resultListener.onFailure(new IllegalStateException("Failing first call."));
                } else {
                    super.getTransformConfiguration(transformId, resultListener);
                }
            }
        };

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, fastRetry(), TimeValue.ZERO);
        var taskExecutor = buildTaskExecutor(transformServices(transformsConfigManager, transformScheduler));

        var transformId = "testNodeOperationStartupRetryWithGetConfigFailure";
        var params = taskParams(transformId);
        putTransformConfiguration(transformsConfigManager, transformId);

        var task = mockTransformTask();
        taskExecutor.nodeOperation(task, params, mock());

        // skip waiting for the scheduler to run the task a second time and just rerun it now
        transformScheduler.scheduleNow(transformId);

        // verify the retry listener set the state to TransformTaskState.STARTED + IndexerState.STOPPED
        verify(task).persistStateToClusterState(argThat(state -> {
            assertThat(TransformTaskState.STARTED, equalTo(state.getTaskState()));
            assertThat(IndexerState.STOPPED, equalTo(state.getIndexerState()));
            return true;
        }), any());
        verify(task).start(isNull(), any());
    }

    public void testNodeOperationStartupRetryWithStartFailure() throws Exception {
        var failFirstCall = new AtomicBoolean(true);
        var transformsConfigManager = new InMemoryTransformConfigManager();

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, fastRetry(), TimeValue.ZERO);
        var transformServices = transformServices(transformsConfigManager, transformScheduler);
        var taskExecutor = buildTaskExecutor(transformServices);

        var transformId = "testNodeOperationStartupRetryWithStartFailure";
        var params = taskParams(transformId);
        putTransformConfiguration(transformsConfigManager, transformId);

        var task = mockTransformTask();
        // Transient cluster-state/master failures -- the kind the startup retry loop is meant to recover from. The
        // MasterNotDiscoveredException mirrors how TransformTask#start reports a persist-state failure forwarded to a node that
        // also had no master. See testNodeOperationDoesNotRetryPermanentStartFailure for the permanent-failure counterpart.
        var transientFailure = randomFrom(
            new NotMasterException("not master"),
            new ElasticsearchException(
                "Error while updating state for transform [" + transformId + "] to [STARTED].",
                new RemoteTransportException("[node][cluster:admin/persistent/update_status]", new MasterNotDiscoveredException())
            )
        );
        doAnswer(ans -> {
            ActionListener<StartTransformAction.Response> listener = ans.getArgument(1);
            if (failFirstCall.compareAndSet(true, false)) {
                listener.onFailure(transientFailure);
            } else {
                listener.onResponse(new StartTransformAction.Response(true));
            }
            return Void.TYPE;
        }).when(task).start(any(), any());
        taskExecutor.nodeOperation(task, params, mock());

        // skip waiting for the scheduler to run the task a second time and just rerun it now
        transformScheduler.scheduleNow(transformId);

        verify(task, times(2)).start(isNull(), any());
        assertThat(transformScheduler.getStats().peekTransformName(), equalTo(transformId));
        verify(transformServices.auditor()).warning(
            eq(transformId),
            assertArg(message -> assertThat(message, startsWith("Failed while starting Transform. Automatically retrying")))
        );
    }

    /**
     * Regression test for the transform startup retry loop bug: a permanent start failure (the
     * task's own state, e.g. {@link CannotStartFailedTransformException}) must not be retried --
     * previously every startup failure was retried forever regardless of type, so a transform that
     * failed permanently (e.g. from memory pressure) would spam
     * "Failed while starting Transform. Automatically retrying..." until force-stopped.
     */
    public void testNodeOperationDoesNotRetryPermanentStartFailure() throws Exception {
        var transformsConfigManager = new InMemoryTransformConfigManager();

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, fastRetry(), TimeValue.ZERO);
        var transformServices = transformServices(transformsConfigManager, transformScheduler);
        var taskExecutor = buildTaskExecutor(transformServices);

        var transformId = "testNodeOperationDoesNotRetryPermanentStartFailure";
        var params = taskParams(transformId);
        putTransformConfiguration(transformsConfigManager, transformId);

        var task = mockTransformTask();
        doAnswer(ans -> {
            ActionListener<StartTransformAction.Response> listener = ans.getArgument(1);
            listener.onFailure(new CannotStartFailedTransformException("failed state"));
            return Void.TYPE;
        }).when(task).start(any(), any());
        taskExecutor.nodeOperation(task, params, mock());

        // there is nothing to "skip waiting" for: no retry should have been scheduled at all
        verify(task, times(1)).start(isNull(), any());
        assertNull(transformScheduler.getStats().peekTransformName());
        // the permanent failure still logs once via the pre-existing "please stop and attempt to start again" path...
        verify(transformServices.auditor(), times(1)).audit(any(), eq(transformId), any());
        // ...but the "Automatically retrying" loop-warning must never fire, since no retry is scheduled
        verify(transformServices.auditor(), never()).warning(any(), any());
    }

    /**
     * Regression test for https://github.com/elastic/ml-team/issues/1623: after a node hosting the transform's task leaves
     * the cluster, the task is reassigned and {@code nodeOperation} reloads the transform's stored state from
     * {@code .transform-internal-*}. If that read transiently fails (e.g. the shard hasn't recovered onto another node
     * yet), an <b>unattended</b> transform must retry the load indefinitely instead of failing -- unattended transforms
     * are contractually never supposed to require manual intervention, but {@code TransformTask#fail} has no
     * unattended check, so previously any caller that reached it (like this reassignment path) could fail one anyway.
     */
    public void testNodeOperationRetriesTransientStateLoadForUnattendedTransform() throws Exception {
        var transformId = "testUnattendedStateLoadRetry";
        var failFirstCall = new AtomicBoolean(true);
        var transformsConfigManager = new InMemoryTransformConfigManager() {
            @Override
            public void getTransformStoredDoc(
                String tid,
                boolean allowNoMatch,
                ActionListener<Tuple<TransformStoredDoc, SeqNoPrimaryTermAndIndex>> listener
            ) {
                if (failFirstCall.compareAndSet(true, false)) {
                    listener.onFailure(new IllegalStateException("shard temporarily unavailable"));
                } else {
                    super.getTransformStoredDoc(tid, allowNoMatch, listener);
                }
            }
        };

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, fastRetry(), TimeValue.ZERO);
        var transformServices = transformServices(transformsConfigManager, transformScheduler);
        var taskExecutor = buildTaskExecutor(transformServices);

        var params = taskParams(transformId);
        putUnattendedTransformConfiguration(transformsConfigManager, transformId);

        // mockTransformTask()'s default stub fails this test outright if task.fail(...) is ever invoked, so reaching the
        // assertions below already proves the transient failure did not fail the task.
        var task = mockTransformTask();
        taskExecutor.nodeOperation(task, params, mock());

        // skip waiting for the scheduler to run the retry and just rerun it now -- this time the load succeeds
        transformScheduler.scheduleNow(transformId);

        verify(task).start(isNull(), any());
        // unattended retries are still observable: one INFO-level audit for the single tolerated attempt
        verify(transformServices.auditor(), times(1)).audit(eq(INFO), eq(transformId), any());
        verify(transformServices.auditor(), never()).audit(eq(WARNING), any(), any());
    }

    /**
     * Unattended transforms retry a transient reassignment-load failure indefinitely (see
     * {@link #testNodeOperationRetriesTransientStateLoadForUnattendedTransform}), but that must not mean the retries are
     * silent: an unattended transform stuck retrying this load forever needs an audit trail an operator can find. It also
     * must not spam the audit log once per {@code frequency} tick forever, so the audit is throttled the same way
     * {@code TransformFailureHandler.logRetry} throttles repeated indexer run-time failures
     * ({@code TransformFailureHandler.LOG_FAILURE_EVERY}).
     */
    public void testNodeOperationThrottlesAuditForRepeatedUnattendedStateLoadRetry() throws Exception {
        var transformId = "testUnattendedStateLoadRetryThrottled";
        // Fail the first 11 attempts (counts 1..11), then let the 12th succeed.
        var failuresRemaining = new AtomicInteger(11);
        var transformsConfigManager = new InMemoryTransformConfigManager() {
            @Override
            public void getTransformStoredDoc(
                String tid,
                boolean allowNoMatch,
                ActionListener<Tuple<TransformStoredDoc, SeqNoPrimaryTermAndIndex>> listener
            ) {
                if (failuresRemaining.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                    listener.onFailure(new IllegalStateException("shard temporarily unavailable"));
                } else {
                    super.getTransformStoredDoc(tid, allowNoMatch, listener);
                }
            }
        };

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, fastRetry(), TimeValue.ZERO);
        var transformServices = transformServices(transformsConfigManager, transformScheduler);
        var taskExecutor = buildTaskExecutor(transformServices);

        var params = taskParams(transformId);
        putUnattendedTransformConfiguration(transformsConfigManager, transformId);

        var task = mockTransformTask();
        taskExecutor.nodeOperation(task, params, mock()); // attempt 1 -- fails, audited (first attempt)
        for (int attempt = 2; attempt <= 11; attempt++) {
            // attempts 2-9, 11 are throttled; attempt 10 is audited (LOG_FAILURE_EVERY)
            transformScheduler.scheduleNow(transformId);
        }
        transformScheduler.scheduleNow(transformId); // attempt 12 -- succeeds

        verify(task).start(isNull(), any());
        // audited only for attempts 1 and 10 -- the other 9 tolerated failures were throttled
        verify(transformServices.auditor(), times(2)).audit(eq(INFO), eq(transformId), any());
        verify(transformServices.auditor(), never()).audit(eq(WARNING), any(), any());
    }

    /**
     * Regression test for the follow-up to https://github.com/elastic/ml-team/issues/1623: an attended transform's
     * stored-state load must retry a transient failure up to its configured {@code num_failure_retries} limit -- like the
     * indexer run-time failure path (TransformFailureHandler) already does -- rather than failing on the very first
     * transient error at this reassignment-time site.
     */
    public void testNodeOperationRetriesTransientStateLoadForAttendedTransformThenFailsAtLimit() throws Exception {
        var transformId = "testAttendedStateLoadFailsAtLimit";
        var transformsConfigManager = new InMemoryTransformConfigManager() {
            @Override
            public void getTransformStoredDoc(
                String tid,
                boolean allowNoMatch,
                ActionListener<Tuple<TransformStoredDoc, SeqNoPrimaryTermAndIndex>> listener
            ) {
                listener.onFailure(new IllegalStateException("shard temporarily unavailable"));
            }
        };

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, fastRetry(), TimeValue.ZERO);
        var transformServices = transformServices(transformsConfigManager, transformScheduler);
        var taskExecutor = buildTaskExecutor(transformServices);

        var params = taskParams(transformId);
        // Forced attended with a small explicit limit (not putTransformConfiguration's random settings): randomTransformConfig
        // can randomize unattended to true or the retry limit to something other than 2, which would make this test flaky.
        putAttendedTransformConfiguration(transformsConfigManager, transformId, 2);

        var task = mockTransformTask();
        var failCalled = new AtomicBoolean(false);
        doAnswer(ans -> {
            failCalled.set(true);
            ActionListener<Void> listener = ans.getArgument(2);
            listener.onResponse(null);
            return null;
        }).when(task).fail(any(), any(), any());

        taskExecutor.nodeOperation(task, params, mock()); // attempt 1 (count=1, within limit of 2) -- retries
        assertFalse(failCalled.get());

        transformScheduler.scheduleNow(transformId); // attempt 2 (count=2, within limit of 2) -- retries
        assertFalse(failCalled.get());

        transformScheduler.scheduleNow(transformId); // attempt 3 (count=3, exceeds limit of 2) -- gives up
        assertTrue(failCalled.get());
        verify(task, never()).start(any(), any());
        // no further retry was scheduled -- the failure is now terminal
        assertNull(transformScheduler.getStats().peekTransformName());
        // one retry-warning audit per tolerated attempt (attempts 1 and 2), none for the terminal 3rd
        verify(transformServices.auditor(), times(2)).audit(eq(WARNING), eq(transformId), any());
    }

    /**
     * Companion to {@link #testNodeOperationRetriesTransientStateLoadForAttendedTransformThenFailsAtLimit}: an attended
     * transform whose transient failure count stays under its configured limit eventually succeeds and starts normally,
     * without ever reaching {@code task.fail(...)}.
     */
    public void testNodeOperationRetriesTransientStateLoadForAttendedTransformThenSucceeds() throws Exception {
        var transformId = "testAttendedStateLoadRetrySucceeds";
        var failFirstCall = new AtomicBoolean(true);
        var transformsConfigManager = new InMemoryTransformConfigManager() {
            @Override
            public void getTransformStoredDoc(
                String tid,
                boolean allowNoMatch,
                ActionListener<Tuple<TransformStoredDoc, SeqNoPrimaryTermAndIndex>> listener
            ) {
                if (failFirstCall.compareAndSet(true, false)) {
                    listener.onFailure(new IllegalStateException("shard temporarily unavailable"));
                } else {
                    super.getTransformStoredDoc(tid, allowNoMatch, listener);
                }
            }
        };

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, fastRetry(), TimeValue.ZERO);
        var taskExecutor = buildTaskExecutor(transformServices(transformsConfigManager, transformScheduler));

        var params = taskParams(transformId);
        putAttendedTransformConfiguration(transformsConfigManager, transformId, 2);

        // mockTransformTask()'s default stub fails this test outright if task.fail(...) is ever invoked, so reaching the
        // assertion below already proves the single transient failure (well within the limit of 2) did not fail the task.
        var task = mockTransformTask();
        taskExecutor.nodeOperation(task, params, mock());

        // skip waiting for the scheduler to run the retry and just rerun it now -- this time the load succeeds
        transformScheduler.scheduleNow(transformId);

        verify(task).start(isNull(), any());
    }

    private void putAttendedTransformConfiguration(TransformConfigManager configManager, String transformId, int numFailureRetries) {
        var base = TransformConfigTests.randomTransformConfig(transformId, TimeValue.timeValueMillis(1), TransformConfigVersion.CURRENT);
        var attendedConfig = new TransformConfig.Builder(base).setSettings(
            new SettingsConfig.Builder().setUnattended(false).setNumFailureRetries(numFailureRetries).build()
        ).build();
        configManager.putTransformConfiguration(attendedConfig, ActionListener.<Boolean>noop().delegateResponse((l, e) -> fail(e)));
    }

    private void putUnattendedTransformConfiguration(TransformConfigManager configManager, String transformId) {
        var base = TransformConfigTests.randomTransformConfig(transformId, TimeValue.timeValueMillis(1), TransformConfigVersion.CURRENT);
        // A fresh SettingsConfig.Builder (rather than one copied from base.getSettings()) so num_failure_retries stays unset:
        // unattended forbids setting it explicitly (validation error), and randomTransformConfig may have randomized it.
        var unattendedConfig = new TransformConfig.Builder(base).setSettings(new SettingsConfig.Builder().setUnattended(true).build())
            .build();
        configManager.putTransformConfiguration(unattendedConfig, ActionListener.<Boolean>noop().delegateResponse((l, e) -> fail(e)));
    }

    public void testNodeOperationLoadsCloudCredentialOnFirstTry() throws Exception {
        assumeTrue("Only relevant if feature flag is enabled", TransformConfig.TRANSFORM_CROSS_PROJECT.isEnabled());

        var transformId = "testCloudCredentialLoad";
        var persisted = randomPersistedCloudCredential("an-id");
        var transformsConfigManager = new InMemoryTransformConfigManager();
        transformsConfigManager.putTransformCloudCredential(transformId, persisted, ActionListener.<Boolean>noop());

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, fastRetry(), TimeValue.ZERO);
        var taskExecutor = buildTaskExecutor(transformServices(transformsConfigManager, transformScheduler));

        var params = taskParams(transformId);
        putTransformConfiguration(transformsConfigManager, transformId, "an-id");
        var task = mockTransformTask();
        taskExecutor.nodeOperation(task, params, mock());

        // success path is synchronous — no scheduler retry needed
        verify(task.getContext()).setPersistedCloudCredential(persisted);
        verify(task).start(isNull(), any());
    }

    public void testNodeOperationRetriesCloudCredentialLoadOnTransientFailure() throws Exception {
        assumeTrue("Only relevant if feature flag is enabled", TransformConfig.TRANSFORM_CROSS_PROJECT.isEnabled());

        var transformId = "testCloudCredentialRetry";
        var persisted = randomPersistedCloudCredential("an-id");
        // Fail twice so we see both (a) the direct first-attempt failure that triggers the scheduler
        // retry path and (b) the scheduler-driven retry's first attempt failing — which flips the
        // task into "Retrying transform start." state.
        var remainingFailures = new java.util.concurrent.atomic.AtomicInteger(2);
        var transformsConfigManager = new InMemoryTransformConfigManager() {
            @Override
            public void getTransformCloudCredentialByTokenId(
                String tokenId,
                boolean allowNoMatch,
                ActionListener<PersistedCloudCredential> listener
            ) {
                if (remainingFailures.getAndDecrement() > 0) {
                    listener.onFailure(new IllegalStateException("system index momentarily unavailable"));
                } else {
                    super.getTransformCloudCredentialByTokenId(tokenId, allowNoMatch, listener);
                }
            }
        };
        transformsConfigManager.putTransformCloudCredential(transformId, persisted, ActionListener.<Boolean>noop());

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, fastRetry(), TimeValue.ZERO);
        var taskExecutor = buildTaskExecutor(transformServices(transformsConfigManager, transformScheduler));

        var params = taskParams(transformId);
        putTransformConfiguration(transformsConfigManager, transformId, "an-id");
        var task = mockTransformTask();
        taskExecutor.nodeOperation(task, params, mock());

        // first attempt failed and queued a scheduler retry; trigger it now instead of waiting
        transformScheduler.scheduleNow(transformId);

        // scheduler-driven retry's first attempt also failed, flipping state to "Retrying transform start."
        verify(task).persistStateToClusterState(argThat(state -> {
            assertThat(TransformTaskState.STARTED, equalTo(state.getTaskState()));
            assertThat(IndexerState.STOPPED, equalTo(state.getIndexerState()));
            return true;
        }), any());

        // trigger the next scheduler tick — this time the load succeeds
        transformScheduler.scheduleNow(transformId);

        verify(task.getContext()).setPersistedCloudCredential(persisted);
        verify(task).start(isNull(), any());
    }

    public void testNodeOperationSweepsDanglingCredentialsOnStartup() throws Exception {
        assumeTrue("Only relevant if feature flag is enabled", TransformConfig.TRANSFORM_CROSS_PROJECT.isEnabled());

        var transformId = "testSweepDangling";
        var activeId = "active-id";
        var danglingId1 = "dangling-1";
        var danglingId2 = "dangling-2";

        var configManager = new InMemoryTransformConfigManager();
        // prime with three credentials: one active, two dangling
        configManager.putTransformCloudCredential(transformId, randomPersistedCloudCredential(activeId), ActionListener.noop());
        configManager.putTransformCloudCredential(transformId, randomPersistedCloudCredential(danglingId1), ActionListener.noop());
        configManager.putTransformCloudCredential(transformId, randomPersistedCloudCredential(danglingId2), ActionListener.noop());
        putTransformConfiguration(configManager, transformId, activeId);

        // mock apiKeyService so revoke calls succeed
        var apiKeyService = mock(org.elasticsearch.xpack.core.security.cloud.InternalCloudApiKeyService.class);
        doAnswer(inv -> {
            ActionListener<Void> l = inv.getArgument(1);
            l.onResponse(null);
            return null;
        }).when(apiKeyService).revokeCloudAuthentication(any(), any());

        var credentialManager = new TransformCloudCredentialManager(
            threadPool,
            null,
            mock(org.elasticsearch.xpack.core.security.cloud.CloudCredentialManager.class),
            apiKeyService,
            configManager,
            mock(TransformAuditor.class)
        );

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, Settings.EMPTY, TimeValue.ZERO);
        var services = transformServicesWithCredentialManager(configManager, transformScheduler, credentialManager);
        var taskExecutor = buildTaskExecutor(services);

        var params = taskParams(transformId);
        var task = mockTransformTask();
        taskExecutor.nodeOperation(task, params, mock());

        // active credential must still be in storage
        var remainingIds = new ArrayList<String>();
        configManager.forEachTransformCloudCredential(
            transformId,
            c -> remainingIds.add(c.id()),
            ActionTestUtils.assertNoFailureListener(ignored -> {})
        );
        assertThat(remainingIds, equalTo(List.of(activeId)));

        // task must start normally after the sweep
        verify(task).start(isNull(), any());
    }

    public void testNodeOperationSweepDoesNotBlockStartupOnListFailure() throws Exception {
        assumeTrue("Only relevant if feature flag is enabled", TransformConfig.TRANSFORM_CROSS_PROJECT.isEnabled());

        var transformId = "testSweepListFailure";
        var activeId = "active-id";

        // config manager that fails the list-by-transformId query
        var configManager = new InMemoryTransformConfigManager() {
            @Override
            public void forEachTransformCloudCredential(
                String tid,
                Consumer<PersistedCloudCredential> action,
                ActionListener<Void> listener
            ) {
                listener.onFailure(new IllegalStateException("index unavailable"));
            }
        };
        var persisted = randomPersistedCloudCredential(activeId);
        configManager.putTransformCloudCredential(transformId, persisted, ActionListener.noop());
        putTransformConfiguration(configManager, transformId, activeId);

        var transformScheduler = new TransformScheduler(Clock.systemUTC(), threadPool, Settings.EMPTY, TimeValue.ZERO);
        // use real credential manager so we can confirm sweep failure is swallowed
        var credentialManager = new TransformCloudCredentialManager(
            threadPool,
            null,
            mock(org.elasticsearch.xpack.core.security.cloud.CloudCredentialManager.class),
            mock(org.elasticsearch.xpack.core.security.cloud.InternalCloudApiKeyService.class),
            configManager,
            mock(TransformAuditor.class)
        );
        var services = transformServicesWithCredentialManager(configManager, transformScheduler, credentialManager);
        var taskExecutor = buildTaskExecutor(services);

        var params = taskParams(transformId);
        var task = mockTransformTask();
        taskExecutor.nodeOperation(task, params, mock());

        // task must still start even though the sweep list failed
        verify(task.getContext()).setPersistedCloudCredential(persisted);
        verify(task).start(isNull(), any());
    }

    private TransformServices transformServicesWithCredentialManager(
        TransformConfigManager configManager,
        TransformScheduler scheduler,
        TransformCloudCredentialManager credentialManager
    ) {
        var mockAuditor = mock(TransformAuditor.class);
        when(credentialManager.wrapWithPersistedIfPresent(any(), any())).thenAnswer(invocation -> invocation.getArgument(0));
        var transformCheckpointService = new TransformCheckpointService(Clock.systemUTC(), configManager, mockAuditor, credentialManager);
        return new TransformServices(
            configManager,
            transformCheckpointService,
            mockAuditor,
            scheduler,
            mock(TransformNode.class),
            mock(CrossProjectModeDecider.class),
            projectId -> false,
            mock(ProjectResolver.class),
            credentialManager,
            Clock.systemUTC()
        );
    }

    private Settings fastRetry() {
        // must be >= [1s]
        return Settings.builder().put(Transform.SCHEDULER_FREQUENCY.getKey(), TimeValue.timeValueSeconds(1)).build();
    }

    private TransformTaskParams taskParams(String transformId) {
        return new TransformTaskParams(transformId, TransformConfigVersion.CURRENT, null, TimeValue.timeValueSeconds(1), false);
    }

    private TransformTask mockTransformTask() {
        var task = mock(TransformTask.class);
        when(task.setAuthState(any(AuthorizationState.class))).thenReturn(task);
        when(task.setNumFailureRetries(anyInt())).thenReturn(task);
        when(task.getParentTaskId()).thenReturn(TaskId.EMPTY_TASK_ID);
        when(task.getProjectId()).thenReturn(projectId.id());
        when(task.getContext()).thenReturn(mock());
        doAnswer(a -> fail(a.getArgument(0, Throwable.class))).when(task).fail(any(Throwable.class), any(String.class), any());
        when(task.getState()).thenReturn(
            new TransformState(TransformTaskState.STOPPED, IndexerState.STOPPED, null, 0, null, null, null, false, null)
        );
        return task;
    }

    private void addIndices(Metadata.Builder metadata, RoutingTable.Builder routingTable) {
        List<String> indices = new ArrayList<>();
        indices.add(TransformInternalIndexConstants.AUDIT_INDEX);
        indices.add(TransformInternalIndexConstants.LATEST_INDEX_NAME);
        for (String indexName : indices) {
            IndexMetadata.Builder indexMetadata = IndexMetadata.builder(indexName);
            indexMetadata.settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.SETTING_INDEX_UUID, "_uuid"));
            metadata.getProject(projectId).put(indexMetadata);
            Index index = new Index(indexName, "_uuid");
            ShardId shardId = new ShardId(index, 0);
            ShardRouting shardRouting = ShardRouting.newUnassigned(
                shardId,
                true,
                RecoverySource.EmptyStoreRecoverySource.INSTANCE,
                new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, ""),
                ShardRouting.Role.DEFAULT,
                RecoveryPriority.UNASSIGNED_NEW_PRIMARY
            );
            shardRouting = shardRouting.initialize("node_id", null, 0L);
            shardRouting = shardRouting.moveToStarted(ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE);
            routingTable.add(
                IndexRoutingTable.builder(index).addIndexShard(new IndexShardRoutingTable.Builder(shardId).addShard(shardRouting))
            );
        }
    }

    private DiscoveryNodes.Builder buildNodes(
        boolean dedicatedTransformNode,
        boolean pastDataNode,
        boolean transformRemoteNodes,
        boolean transformLocalOnlyNodes,
        boolean currentDataNode
    ) {
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();

        if (dedicatedTransformNode) {
            nodes.add(
                DiscoveryNodeUtils.builder("dedicated-transform-node")
                    .roles(
                        Set.of(
                            DiscoveryNodeRole.MASTER_ROLE,
                            DiscoveryNodeRole.REMOTE_CLUSTER_CLIENT_ROLE,
                            DiscoveryNodeRole.TRANSFORM_ROLE
                        )
                    )
                    .attributes(
                        Map.of(TransformConfigVersion.TRANSFORM_CONFIG_VERSION_NODE_ATTR, TransformConfigVersion.CURRENT.toString())
                    )
                    .build()
            );
        }

        if (pastDataNode) {
            nodes.add(
                DiscoveryNodeUtils.builder("past-data-node-1")
                    .roles(
                        Set.of(
                            DiscoveryNodeRole.DATA_ROLE,
                            DiscoveryNodeRole.MASTER_ROLE,
                            DiscoveryNodeRole.REMOTE_CLUSTER_CLIENT_ROLE,
                            DiscoveryNodeRole.TRANSFORM_ROLE
                        )
                    )
                    .attributes(
                        Map.of(TransformConfigVersion.TRANSFORM_CONFIG_VERSION_NODE_ATTR, TransformConfigVersion.V_7_7_0.toString())
                    )
                    .build()
            );
        }

        if (transformRemoteNodes) {
            nodes.add(
                DiscoveryNodeUtils.builder("current-data-node-with-2-tasks")
                    .roles(
                        Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.REMOTE_CLUSTER_CLIENT_ROLE, DiscoveryNodeRole.TRANSFORM_ROLE)
                    )
                    .attributes(
                        Map.of(TransformConfigVersion.TRANSFORM_CONFIG_VERSION_NODE_ATTR, TransformConfigVersion.CURRENT.toString())
                    )
                    .build()
            )
                .add(
                    DiscoveryNodeUtils.builder("current-data-node-with-1-tasks")
                        .roles(
                            Set.of(
                                DiscoveryNodeRole.MASTER_ROLE,
                                DiscoveryNodeRole.REMOTE_CLUSTER_CLIENT_ROLE,
                                DiscoveryNodeRole.TRANSFORM_ROLE
                            )
                        )
                        .attributes(
                            Map.of(TransformConfigVersion.TRANSFORM_CONFIG_VERSION_NODE_ATTR, TransformConfigVersion.CURRENT.toString())
                        )
                        .build()
                );
        }

        if (transformLocalOnlyNodes) {
            nodes.add(
                DiscoveryNodeUtils.builder("current-data-node-with-0-tasks-transform-remote-disabled")
                    .roles(Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.MASTER_ROLE, DiscoveryNodeRole.TRANSFORM_ROLE))
                    .attributes(
                        Map.of(TransformConfigVersion.TRANSFORM_CONFIG_VERSION_NODE_ATTR, TransformConfigVersion.CURRENT.toString())
                    )
                    .build()
            );
        }

        if (currentDataNode) {
            nodes.add(
                DiscoveryNodeUtils.builder("current-data-node-with-transform-disabled")
                    .roles(Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.MASTER_ROLE, DiscoveryNodeRole.REMOTE_CLUSTER_CLIENT_ROLE))
                    .attributes(
                        Map.of(TransformConfigVersion.TRANSFORM_CONFIG_VERSION_NODE_ATTR, TransformConfigVersion.CURRENT.toString())
                    )
                    .build()
            );
        }

        return nodes;
    }

    private ClusterState buildClusterState(DiscoveryNodes.Builder nodes) {
        Metadata.Builder metadata = metadataWithProject().clusterUUID("cluster-uuid");
        RoutingTable.Builder routingTable = RoutingTable.builder();
        addIndices(metadata, routingTable);
        PersistentTasksCustomMetadata.Builder pTasksBuilder = PersistentTasksCustomMetadata.builder()
            .addTask(
                "transform-task-1",
                TransformTaskParams.NAME,
                new TransformTaskParams("transform-task-1", TransformConfigVersion.CURRENT, null, false),
                new PersistentTasksCustomMetadata.Assignment("current-data-node-with-1-tasks", "")
            )
            .addTask(
                "transform-task-2",
                TransformTaskParams.NAME,
                new TransformTaskParams("transform-task-2", TransformConfigVersion.CURRENT, null, false),
                new PersistentTasksCustomMetadata.Assignment("current-data-node-with-2-tasks", "")
            )
            .addTask(
                "transform-task-3",
                TransformTaskParams.NAME,
                new TransformTaskParams("transform-task-3", TransformConfigVersion.CURRENT, null, false),
                new PersistentTasksCustomMetadata.Assignment("current-data-node-with-2-tasks", "")
            );

        PersistentTasksCustomMetadata pTasks = pTasksBuilder.build();
        metadata.getProject(projectId).putCustom(PersistentTasksCustomMetadata.TYPE, pTasks);

        ClusterState.Builder csBuilder = ClusterState.builder(new ClusterName("_name")).nodes(nodes);
        csBuilder.putRoutingTable(projectId, routingTable.build());
        csBuilder.metadata(metadata);

        return csBuilder.build();
    }

    private Metadata.Builder metadataWithProject() {
        return Metadata.builder().put(ProjectMetadata.builder(projectId));
    }

    private static final String MISSING_CREDS_ID = "missing-creds-transform";

    private TransformConfig configWithCredentials(Map<String, String> headers, String credentialId) {
        var base = TransformConfigTests.randomTransformConfig(
            MISSING_CREDS_ID,
            TimeValue.timeValueMillis(1),
            TransformConfigVersion.CURRENT
        );
        return new TransformConfig.Builder(base).setHeaders(headers).setCredentialId(credentialId).build();
    }

    private static TransformContext newContext() {
        return new TransformContext(TransformTaskState.STARTED, "", 0, mock(TransformContext.Listener.class));
    }

    private TransformPersistentTasksExecutor missingCredentialsExecutor(
        boolean securityEnabled,
        boolean serverless,
        TransformAuditor auditor,
        TransformMeterRegistry meter
    ) {
        var services = transformServices(
            new InMemoryTransformConfigManager(),
            new TransformScheduler(Clock.systemUTC(), threadPool, Settings.EMPTY, TimeValue.ZERO),
            auditor
        );
        var settings = Settings.builder()
            .put(XPackSettings.SECURITY_ENABLED.getKey(), securityEnabled)
            .put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, serverless)
            .build();
        return buildTaskExecutor(services, settings, meter);
    }

    public void testMissingCredentialsServerlessRecordsMetric() {
        var auditor = mock(TransformAuditor.class);
        var counter = mock(LongCounter.class);
        var meter = new TransformMeterRegistry(mock(LongCounter.class), counter);
        var context = newContext();
        var executor = missingCredentialsExecutor(true, true, auditor, meter);

        executor.maybeReportMissingCredentials(context, configWithCredentials(null, null));
        assertTrue(context.isMissingCredentials());

        verify(counter, times(1)).increment();
        // audit is deferred pending approval; only the metric is recorded
        verify(auditor, never()).warning(any(), any());
    }

    public void testMissingCredentialsNonServerlessRecordsOnlyOnTask() {
        var auditor = mock(TransformAuditor.class);
        var counter = mock(LongCounter.class);
        var meter = new TransformMeterRegistry(mock(LongCounter.class), counter);
        var context = newContext();
        var executor = missingCredentialsExecutor(true, false, auditor, meter);

        executor.maybeReportMissingCredentials(context, configWithCredentials(null, null));
        assertTrue(context.isMissingCredentials());

        verify(counter, never()).increment();
        verify(auditor, never()).warning(any(), any());
    }

    public void testNonSecurityHeadersOnlyStillCountAsMissing() {
        var auditor = mock(TransformAuditor.class);
        var counter = mock(LongCounter.class);
        var meter = new TransformMeterRegistry(mock(LongCounter.class), counter);
        var context = newContext();
        var executor = missingCredentialsExecutor(true, true, auditor, meter);

        executor.maybeReportMissingCredentials(context, configWithCredentials(Map.of("x-trace-id", "abc"), null));
        assertTrue(context.isMissingCredentials());

        verify(counter, times(1)).increment();
    }

    public void testSecurityDisabledReportsNothing() {
        var auditor = mock(TransformAuditor.class);
        var counter = mock(LongCounter.class);
        var meter = new TransformMeterRegistry(mock(LongCounter.class), counter);
        var context = newContext();
        var executor = missingCredentialsExecutor(false, true, auditor, meter);

        executor.maybeReportMissingCredentials(context, configWithCredentials(null, null));
        assertFalse(context.isMissingCredentials());

        verify(counter, never()).increment();
    }

    public void testCredentialIdPresentReportsNothing() {
        var auditor = mock(TransformAuditor.class);
        var counter = mock(LongCounter.class);
        var meter = new TransformMeterRegistry(mock(LongCounter.class), counter);
        var context = newContext();
        var executor = missingCredentialsExecutor(true, true, auditor, meter);

        executor.maybeReportMissingCredentials(context, configWithCredentials(null, "cred-1"));
        assertFalse(context.isMissingCredentials());

        verify(counter, never()).increment();
    }

    public void testSecurityHeaderPresentReportsNothing() {
        var context = newContext();
        var counter = mock(LongCounter.class);
        var meter = new TransformMeterRegistry(mock(LongCounter.class), counter);
        var executor = missingCredentialsExecutor(true, true, mock(TransformAuditor.class), meter);

        executor.maybeReportMissingCredentials(context, configWithCredentials(Map.of("_xpack_security_authentication", "auth"), null));
        assertFalse(context.isMissingCredentials());

        verify(counter, never()).increment();
    }

    private TransformPersistentTasksExecutor buildTaskExecutor() {
        var transformServices = transformServices(
            new InMemoryTransformConfigManager(),
            new TransformScheduler(Clock.systemUTC(), threadPool, Settings.EMPTY, TimeValue.ZERO)
        );
        return buildTaskExecutor(transformServices);
    }

    private TransformServices transformServices(TransformConfigManager configManager, TransformScheduler scheduler) {
        return transformServices(configManager, scheduler, mock(TransformAuditor.class));
    }

    private TransformServices transformServices(
        TransformConfigManager configManager,
        TransformScheduler scheduler,
        TransformAuditor mockAuditor
    ) {
        var cloudCredentialManager = mock(TransformCloudCredentialManager.class);
        when(cloudCredentialManager.wrapWithPersistedIfPresent(any(), any())).thenAnswer(invocation -> invocation.getArgument(0));
        var transformCheckpointService = new TransformCheckpointService(
            Clock.systemUTC(),
            configManager,
            mockAuditor,
            cloudCredentialManager
        );
        return new TransformServices(
            configManager,
            transformCheckpointService,
            mockAuditor,
            scheduler,
            mock(TransformNode.class),
            mock(CrossProjectModeDecider.class),
            projectId -> false,
            mock(ProjectResolver.class),
            mock(TransformCloudCredentialManager.class),
            Clock.systemUTC()
        );
    }

    private TransformPersistentTasksExecutor buildTaskExecutor(TransformServices transformServices) {
        return buildTaskExecutor(transformServices, Settings.EMPTY, TransformMeterRegistry.noOp());
    }

    private TransformPersistentTasksExecutor buildTaskExecutor(
        TransformServices transformServices,
        Settings settings,
        TransformMeterRegistry transformMeterRegistry
    ) {
        return new TransformPersistentTasksExecutor(
            mock(Client.class),
            transformServices,
            threadPool,
            clusterService(),
            settings,
            new DefaultTransformExtension(),
            indexNameExpressionResolver(),
            autoMigration,
            transformMeterRegistry
        );
    }

    private IndexNameExpressionResolver indexNameExpressionResolver() {
        return TestIndexNameExpressionResolver.newInstance(TestProjectResolvers.singleProjectOnly(projectId));
    }

    private ClusterService clusterService() {
        var clusterService = mock(ClusterService.class);
        var cSettings = new ClusterSettings(Settings.EMPTY, Set.of(Transform.NUM_FAILURE_RETRIES_SETTING));
        when(clusterService.getClusterSettings()).thenReturn(cSettings);
        when(clusterService.state()).thenReturn(TransformInternalIndexTests.randomTransformClusterState(projectId));
        return clusterService;
    }
}
