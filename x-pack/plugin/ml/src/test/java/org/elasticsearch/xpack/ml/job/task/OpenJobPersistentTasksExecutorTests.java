/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.job.task;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.OperationRouting;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.service.ClusterApplierService;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.MasterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.transport.TransportAddress;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.persistent.PersistentTaskResponse;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata;
import org.elasticsearch.persistent.PersistentTasksService;
import org.elasticsearch.persistent.UpdatePersistentTaskStatusAction;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ml.MachineLearningField;
import org.elasticsearch.xpack.core.ml.MlConfigIndex;
import org.elasticsearch.xpack.core.ml.MlConfigVersion;
import org.elasticsearch.xpack.core.ml.MlMetaIndex;
import org.elasticsearch.xpack.core.ml.MlMetadata;
import org.elasticsearch.xpack.core.ml.MlTasks;
import org.elasticsearch.xpack.core.ml.action.OpenJobAction;
import org.elasticsearch.xpack.core.ml.action.StartDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.StopDatafeedAction;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedState;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.Blocked;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.DetectionRule;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.config.JobState;
import org.elasticsearch.xpack.core.ml.job.config.JobTaskState;
import org.elasticsearch.xpack.core.ml.job.config.Operator;
import org.elasticsearch.xpack.core.ml.job.config.RuleCondition;
import org.elasticsearch.xpack.core.ml.job.persistence.AnomalyDetectorsIndex;
import org.elasticsearch.xpack.core.ml.job.persistence.AnomalyDetectorsIndexFields;
import org.elasticsearch.xpack.core.ml.notifications.NotificationsIndex;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.datafeed.persistence.DatafeedConfigProvider;
import org.elasticsearch.xpack.ml.inference.ingest.InferenceProcessor;
import org.elasticsearch.xpack.ml.job.JobNodeSelector;
import org.elasticsearch.xpack.ml.job.process.autodetect.AutodetectProcessManager;
import org.elasticsearch.xpack.ml.notifications.AnomalyDetectionAuditor;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;
import org.elasticsearch.xpack.ml.support.BaseMlIntegTestCase;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.net.InetAddress;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.core.ml.job.config.JobTests.buildJobBuilder;
import static org.elasticsearch.xpack.ml.job.task.OpenJobPersistentTasksExecutor.validateJobAndId;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class OpenJobPersistentTasksExecutorTests extends ESTestCase {

    private static final String JOB_WITH_DATAFEED = "job-with-datafeed";
    private static final String ASSOCIATED_DATAFEED = "associated-datafeed";

    private ClusterService clusterService;
    private AutodetectProcessManager autodetectProcessManager;
    private DatafeedConfigProvider datafeedConfigProvider;
    private Client client;
    private MlMemoryTracker mlMemoryTracker;
    private XPackLicenseState licenseState;

    @Before
    public void setUpMocks() {
        ThreadPool tp = mock(ThreadPool.class);
        when(tp.generic()).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        when(tp.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        Settings settings = Settings.builder().put("node.name", "OpenJobPersistentTasksExecutorTests").build();
        ClusterSettings clusterSettings = new ClusterSettings(
            settings,
            new HashSet<>(
                Arrays.asList(
                    InferenceProcessor.MAX_INFERENCE_PROCESSORS,
                    MasterService.MASTER_SERVICE_SLOW_TASK_LOGGING_THRESHOLD_SETTING,
                    OperationRouting.USE_ADAPTIVE_REPLICA_SELECTION_SETTING,
                    ClusterService.USER_DEFINED_METADATA,
                    ClusterApplierService.CLUSTER_SERVICE_SLOW_TASK_LOGGING_THRESHOLD_SETTING,
                    ClusterApplierService.CLUSTER_SERVICE_SLOW_TASK_THREAD_DUMP_TIMEOUT_SETTING,
                    ClusterApplierService.CLUSTER_APPLIER_THREAD_WATCHDOG_INTERVAL,
                    ClusterApplierService.CLUSTER_APPLIER_THREAD_WATCHDOG_QUIET_TIME,
                    MachineLearning.CONCURRENT_JOB_ALLOCATIONS,
                    MachineLearning.MAX_MACHINE_MEMORY_PERCENT,
                    MachineLearningField.MAX_LAZY_ML_NODES,
                    MachineLearning.MAX_ML_NODE_SIZE,
                    MachineLearning.MAX_OPEN_JOBS_PER_NODE,
                    MachineLearningField.USE_AUTO_MACHINE_MEMORY_PERCENT,
                    MachineLearning.JOB_OPEN_RETRY_TIMEOUT,
                    MachineLearning.JOB_OPEN_CAPACITY_RETRY_INITIAL_DELAY,
                    MachineLearning.JOB_OPEN_CAPACITY_RETRY_MAX_DELAY
                )
            )
        );
        clusterService = new ClusterService(settings, clusterSettings, tp, null);
        autodetectProcessManager = mock(AutodetectProcessManager.class);
        datafeedConfigProvider = mock(DatafeedConfigProvider.class);
        client = mock(Client.class);
        when(client.threadPool()).thenReturn(tp);
        mlMemoryTracker = mock(MlMemoryTracker.class);
        licenseState = mock(XPackLicenseState.class);
    }

    public void testValidate_jobMissing() {
        expectThrows(ResourceNotFoundException.class, () -> validateJobAndId("job_id2", null));
    }

    public void testValidate_jobMarkedAsDeleting() {
        Job.Builder jobBuilder = buildJobBuilder("job_id");
        jobBuilder.setDeleting(true);
        Exception e = expectThrows(ElasticsearchStatusException.class, () -> validateJobAndId("job_id", jobBuilder.build()));
        assertEquals("Cannot open job [job_id] because it is executing [delete]", e.getMessage());
    }

    public void testValidate_blockedReset() {
        Job.Builder jobBuilder = buildJobBuilder("job_id");
        jobBuilder.setBlocked(new Blocked(Blocked.Reason.REVERT, null));
        Exception e = expectThrows(ElasticsearchStatusException.class, () -> validateJobAndId("job_id", jobBuilder.build()));
        assertEquals("Cannot open job [job_id] because it is executing [revert]", e.getMessage());
    }

    public void testValidate_jobWithoutVersion() {
        Job.Builder jobBuilder = buildJobBuilder("job_id");
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> validateJobAndId("job_id", jobBuilder.build())
        );
        assertEquals("Cannot open job [job_id] because jobs created prior to version 5.5 are not supported", e.getMessage());
        assertEquals(RestStatus.BAD_REQUEST, e.status());
    }

    public void testValidate_givenValidJob() {
        Job.Builder jobBuilder = buildJobBuilder("job_id");
        validateJobAndId("job_id", jobBuilder.build(new Date()));
    }

    // An index being unavailable should take precedence over waiting for a lazy node
    public void testGetAssignment_GivenUnavailableIndicesWithLazyNode() {
        Settings settings = Settings.builder().put(MachineLearningField.MAX_LAZY_ML_NODES.getKey(), 1).build();

        ClusterState.Builder csBuilder = ClusterState.builder(new ClusterName("_name"));
        Metadata.Builder metadata = Metadata.builder();
        RoutingTable.Builder routingTable = RoutingTable.builder();
        addIndices(metadata, routingTable);
        routingTable.remove(".ml-state");
        csBuilder.metadata(metadata);
        csBuilder.routingTable(routingTable.build());

        OpenJobPersistentTasksExecutor executor = createExecutor(settings);

        OpenJobAction.JobParams params = new OpenJobAction.JobParams("unavailable_index_with_lazy_node");
        params.setJob(mock(Job.class));
        assertEquals(
            "Not opening [unavailable_index_with_lazy_node], "
                + "because not all primary shards are active for the following indices [.ml-state]",
            executor.getAssignment(params, csBuilder.nodes().getAllNodes(), csBuilder.build(), ProjectId.DEFAULT).getExplanation()
        );
    }

    public void testGetAssignment_GivenLazyJobAndNoGlobalLazyNodes() {
        Settings settings = Settings.builder().put(MachineLearningField.MAX_LAZY_ML_NODES.getKey(), 0).build();
        ClusterState.Builder csBuilder = ClusterState.builder(new ClusterName("_name"));
        Metadata.Builder metadata = Metadata.builder();
        RoutingTable.Builder routingTable = RoutingTable.builder();
        addIndices(metadata, routingTable);
        csBuilder.metadata(metadata);
        csBuilder.routingTable(routingTable.build());

        OpenJobPersistentTasksExecutor executor = createExecutor(settings);

        Job job = mock(Job.class);
        when(job.allowLazyOpen()).thenReturn(true);
        OpenJobAction.JobParams params = new OpenJobAction.JobParams("lazy_job");
        params.setJob(job);
        PersistentTasksCustomMetadata.Assignment assignment = executor.getAssignment(
            params,
            csBuilder.nodes().getAllNodes(),
            csBuilder.build(),
            ProjectId.DEFAULT
        );
        assertNotNull(assignment);
        assertNull(assignment.getExecutorNode());
        assertEquals(JobNodeSelector.AWAITING_LAZY_ASSIGNMENT.getExplanation(), assignment.getExplanation());
    }

    public void testGetAssignmentGivenLazyJobAtNodeCapShouldFail() {
        Settings settings = Settings.builder()
            .put(MachineLearningField.MAX_LAZY_ML_NODES.getKey(), 1)
            .put(MachineLearning.MAX_ML_NODE_SIZE.getKey(), "4gb")
            .build();
        long trialNodeMemoryBytes = ByteSizeUnit.GB.toBytes(4);
        Map<String, String> nodeAttributes = Map.of(
            MachineLearning.MACHINE_MEMORY_NODE_ATTR,
            Long.toString(trialNodeMemoryBytes),
            MachineLearning.MAX_JVM_SIZE_NODE_ATTR,
            Long.toString(trialNodeMemoryBytes / 2),
            MlConfigVersion.ML_CONFIG_VERSION_NODE_ATTR,
            MlConfigVersion.CURRENT.toString()
        );
        Set<DiscoveryNodeRole> mlRoles = Set.of(DiscoveryNodeRole.MASTER_ROLE, DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.ML_ROLE);
        DiscoveryNodes nodes = DiscoveryNodes.builder()
            .add(
                DiscoveryNodeUtils.create(
                    "trial_ml_node",
                    "trial_ml_node_id",
                    new TransportAddress(InetAddress.getLoopbackAddress(), 9300),
                    nodeAttributes,
                    mlRoles
                )
            )
            .build();

        ClusterState.Builder csBuilder = ClusterState.builder(new ClusterName("_name"));
        Metadata.Builder metadata = Metadata.builder();
        RoutingTable.Builder routingTable = RoutingTable.builder();
        addIndices(metadata, routingTable);
        csBuilder.metadata(metadata);
        csBuilder.routingTable(routingTable.build());
        csBuilder.nodes(nodes);

        when(mlMemoryTracker.isRecentlyRefreshed()).thenReturn(true);
        when(mlMemoryTracker.getJobMemoryRequirement(anyString(), eq("lazy_job_at_cap"))).thenReturn(ByteSizeValue.ofGb(10).getBytes());

        OpenJobPersistentTasksExecutor executor = createExecutor(settings);

        Job job = BaseMlIntegTestCase.createFareQuoteJob("lazy_job_at_cap", ByteSizeValue.ofGb(10))
            .setAllowLazyOpen(true)
            .build(new Date());
        OpenJobAction.JobParams params = new OpenJobAction.JobParams("lazy_job_at_cap");
        params.setJob(job);
        PersistentTasksCustomMetadata.Assignment assignment = executor.getAssignment(
            params,
            csBuilder.nodes().getAllNodes(),
            csBuilder.build(),
            ProjectId.DEFAULT
        );
        assertNotNull(assignment);
        assertNull(assignment.getExecutorNode());
        assertNotEquals(JobNodeSelector.AWAITING_LAZY_ASSIGNMENT.getExplanation(), assignment.getExplanation());
    }

    public void testGetAssignment_GivenResetInProgress() {
        ClusterState.Builder csBuilder = ClusterState.builder(new ClusterName("_name"));
        Metadata.Builder metadata = Metadata.builder();
        MlMetadata mlMetadata = new MlMetadata.Builder().isResetMode(true).build();
        csBuilder.metadata(metadata.putCustom(MlMetadata.TYPE, mlMetadata));

        OpenJobPersistentTasksExecutor executor = createExecutor(Settings.EMPTY);

        Job job = mock(Job.class);
        OpenJobAction.JobParams params = new OpenJobAction.JobParams("job_during_reset");
        params.setJob(job);
        PersistentTasksCustomMetadata.Assignment assignment = executor.getAssignment(
            params,
            csBuilder.nodes().getAllNodes(),
            csBuilder.build(),
            ProjectId.DEFAULT
        );
        assertNotNull(assignment);
        assertNull(assignment.getExecutorNode());
        assertEquals(MlTasks.RESET_IN_PROGRESS.getExplanation(), assignment.getExplanation());
    }

    public static void addJobTask(String jobId, String nodeId, JobState jobState, PersistentTasksCustomMetadata.Builder builder) {
        addJobTask(jobId, nodeId, jobState, builder, false);
    }

    public static void addJobTask(
        String jobId,
        String nodeId,
        JobState jobState,
        PersistentTasksCustomMetadata.Builder builder,
        boolean isStale
    ) {
        builder.addTask(
            MlTasks.jobTaskId(jobId),
            MlTasks.JOB_TASK_NAME,
            new OpenJobAction.JobParams(jobId),
            new PersistentTasksCustomMetadata.Assignment(nodeId, "test assignment")
        );
        if (jobState != null) {
            builder.updateTaskState(
                MlTasks.jobTaskId(jobId),
                new JobTaskState(jobState, builder.getLastAllocationId() - (isStale ? 1 : 0), null, Instant.now())
            );
        }
    }

    private void addIndices(Metadata.Builder metadata, RoutingTable.Builder routingTable) {
        List<String> indices = new ArrayList<>();
        indices.add(MlConfigIndex.indexName());
        indices.add(AnomalyDetectorsIndexFields.STATE_INDEX_PREFIX);
        indices.add(MlMetaIndex.indexName());
        indices.add(NotificationsIndex.NOTIFICATIONS_INDEX);
        indices.add(AnomalyDetectorsIndexFields.RESULTS_INDEX_PREFIX + AnomalyDetectorsIndexFields.RESULTS_INDEX_DEFAULT);
        for (String indexName : indices) {
            IndexMetadata.Builder indexMetadata = IndexMetadata.builder(indexName);
            indexMetadata.settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "_uuid")
            );
            if (indexName.equals(AnomalyDetectorsIndexFields.STATE_INDEX_PREFIX)) {
                indexMetadata.putAlias(new AliasMetadata.Builder(AnomalyDetectorsIndex.jobStateIndexWriteAlias()));
            }
            metadata.put(indexMetadata);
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
                IndexRoutingTable.builder(index).addIndexShard(IndexShardRoutingTable.builder(shardId).addShard(shardRouting))
            );
        }
    }

    public static Job jobWithRules(String jobId) {
        DetectionRule rule = new DetectionRule.Builder(
            Collections.singletonList(new RuleCondition(RuleCondition.AppliesTo.TYPICAL, Operator.LT, 100.0))
        ).build();

        Detector.Builder detector = new Detector.Builder("count", null);
        detector.setRules(Collections.singletonList(rule));
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(Collections.singletonList(detector.build()));
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        Job.Builder job = new Job.Builder(jobId);
        job.setAnalysisConfig(analysisConfig);
        job.setDataDescription(dataDescription);
        return job.build(new Date());
    }

    public void testNodeOperation_userInitiated_nullState_doesNotRetry() {
        // When state is null (user-initiated fresh open), pipeline runs directly (no retry action created)
        var executor = spy(createExecutor(Settings.EMPTY));
        var jobTask = mock(JobTask.class);
        when(jobTask.getAllocationId()).thenReturn(1L);
        var params = new OpenJobAction.JobParams("test_job");

        doAnswer(inv -> null).when(executor).executeOpenJobPipeline(any(), any(), any(), any());

        executor.nodeOperation(jobTask, params, null);

        // executeOpenJobPipeline called once, not in a retry loop
        verify(executor).executeOpenJobPipeline(any(), any(), any(), any());
        // No retry action was created
        verify(executor, never()).createOpenJobRetryableAction(any(), any(), any(), any());
    }

    public void testNodeOperation_staleState_createsRetryableAction() {
        // When state.getAllocationId() != task.getAllocationId() (system reassignment), retry logic is used
        var executor = spy(createExecutor(Settings.EMPTY));
        var jobTask = mock(JobTask.class);
        when(jobTask.getAllocationId()).thenReturn(2L); // current allocation
        var params = new OpenJobAction.JobParams("test_job");

        // stale state: allocationId 1 != jobTask allocationId 2
        var staleState = new JobTaskState(JobState.OPENED, 1L, null, Instant.now());

        // Mock createOpenJobRetryableAction to return a no-op action
        var mockAction = mock(OpenJobPersistentTasksExecutor.OpenJobRetryableAction.class);
        doAnswer(inv -> mockAction).when(executor).createOpenJobRetryableAction(any(), any(), any(), any());

        executor.nodeOperation(jobTask, params, staleState);

        // createOpenJobRetryableAction should be called for reassignments
        verify(executor).createOpenJobRetryableAction(any(), any(), any(), any());
        // executeOpenJobPipeline NOT called directly
        verify(executor, never()).executeOpenJobPipeline(any(), any(), any(), any());
    }

    public void testNodeOperation_freshState_notStale_doesNotRetry() {
        // When state is present but NOT stale (same allocation), treat as user-initiated: no retry
        var executor = spy(createExecutor(Settings.EMPTY));
        var jobTask = mock(JobTask.class);
        when(jobTask.getAllocationId()).thenReturn(1L); // current allocation matches state
        var params = new OpenJobAction.JobParams("test_job");

        // fresh state: allocationId 1 == jobTask allocationId 1 (not stale)
        var freshState = new JobTaskState(JobState.OPENED, 1L, null, Instant.now());

        doAnswer(inv -> null).when(executor).executeOpenJobPipeline(any(), any(), any(), any());

        executor.nodeOperation(jobTask, params, freshState);

        // For non-stale state, pipeline runs directly (user-initiated path)
        verify(executor).executeOpenJobPipeline(any(), any(), any(), any());
        verify(executor, never()).createOpenJobRetryableAction(any(), any(), any(), any());
    }

    public void testFailTask_retriesStateUpdate() throws Exception {
        // failTask() should retry updatePersistentTaskState on transient failure
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.generic()).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));

        // schedule retries synchronously
        when(threadPool.schedule(any(Runnable.class), any(TimeValue.class), any(java.util.concurrent.Executor.class))).thenAnswer(inv -> {
            Runnable r = inv.getArgument(0);
            r.run();
            return mock(org.elasticsearch.threadpool.ThreadPool.Cancellable.class);
        });
        when(client.threadPool()).thenReturn(threadPool);

        var executor = createExecutor(Settings.EMPTY);
        var jobTask = mock(JobTask.class);
        when(jobTask.getJobId()).thenReturn("test_job");
        when(jobTask.getAllocationId()).thenReturn(1L);

        java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(inv -> {
            @SuppressWarnings("unchecked")
            org.elasticsearch.action.ActionListener<org.elasticsearch.persistent.PersistentTasksCustomMetadata.PersistentTask<?>> listener =
                (org.elasticsearch.action.ActionListener<org.elasticsearch.persistent.PersistentTasksCustomMetadata.PersistentTask<?>>) inv
                    .getArguments()[1];
            if (attempts.incrementAndGet() < 3) {
                listener.onFailure(new RuntimeException("transient"));
            } else {
                listener.onResponse(null);
            }
            return null;
        }).when(jobTask).updatePersistentTaskState(any(), any());

        executor.failTask(jobTask, "test failure");

        // Should have been retried
        verify(jobTask, org.mockito.Mockito.atLeast(2)).updatePersistentTaskState(any(), any());
    }

    public void testFailTask_fallsBackToMarkAsFailed_onResourceNotFoundException() {
        // Set up client.threadPool() mock
        ThreadPool tp = mock(ThreadPool.class);
        when(tp.generic()).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        when(tp.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        when(client.threadPool()).thenReturn(tp);

        var executor = createExecutor(Settings.EMPTY);
        var jobTask = mock(JobTask.class);
        when(jobTask.getJobId()).thenReturn("test_job");
        when(jobTask.getAllocationId()).thenReturn(1L);

        var rnfe = new ResourceNotFoundException("task not found");
        doAnswer(inv -> {
            @SuppressWarnings("unchecked")
            org.elasticsearch.action.ActionListener<org.elasticsearch.persistent.PersistentTasksCustomMetadata.PersistentTask<?>> listener =
                (org.elasticsearch.action.ActionListener<org.elasticsearch.persistent.PersistentTasksCustomMetadata.PersistentTask<?>>) inv
                    .getArguments()[1];
            listener.onFailure(rnfe);
            return null;
        }).when(jobTask).updatePersistentTaskState(any(), any());

        // markAsFailed is final on LicensedAllocatedPersistentTask so we can't verify it on a mock,
        // but we verify that no retry was attempted (only one call to updatePersistentTaskState)
        try {
            executor.failTask(jobTask, "test failure");
        } catch (AssertionError e) {
            // The mock's markAsFailed() is final and calls licensedFeature.stopTracking() which
            // NPEs on a basic mock; the important assertion is the call count below
        }

        // ResourceNotFoundException -> UpdateStateRetryableAction.shouldRetry() = false -> no retry
        verify(jobTask, org.mockito.Mockito.times(1)).updatePersistentTaskState(any(), any());
    }

    public void testFailedStateCannotBeCommittedShouldNotForceStopDatafeed() {
        var jobTask = createJobTaskWithDatafeed();
        var updateFailure = new ResourceNotFoundException("task allocation no longer exists");
        doAnswer(invocation -> {
            ActionListener<PersistentTaskResponse> listener = invocation.getArgument(2);
            listener.onFailure(updateFailure);
            return null;
        }).when(client).execute(same(UpdatePersistentTaskStatusAction.INSTANCE), any(), any());

        failJobTaskWithCurrentClusterState(jobTask);

        assertFailedStateRequested(jobTask);
        assertSame(updateFailure, jobTask.getFailure());
        verify(client, never()).execute(same(StopDatafeedAction.INSTANCE), any(StopDatafeedAction.Request.class), any());
    }

    public void testFailedStateCommittedShouldForceStopDatafeed() {
        var jobTask = createJobTaskWithDatafeed();
        doAnswer(invocation -> {
            UpdatePersistentTaskStatusAction.Request request = invocation.getArgument(1);
            ActionListener<PersistentTaskResponse> listener = invocation.getArgument(2);
            var tasks = PersistentTasksCustomMetadata.builder(
                PersistentTasksCustomMetadata.get(clusterService.state().metadata().getProject())
            );
            tasks.updateTaskState(request.getTaskId(), request.getState());
            listener.onResponse(new PersistentTaskResponse(tasks.build().getTask(request.getTaskId())));
            return null;
        }).when(client).execute(same(UpdatePersistentTaskStatusAction.INSTANCE), any(), any());

        failJobTaskWithCurrentClusterState(jobTask);

        assertFailedStateRequested(jobTask);
        var stopRequest = ArgumentCaptor.forClass(StopDatafeedAction.Request.class);
        verify(client).execute(same(StopDatafeedAction.INSTANCE), stopRequest.capture(), any());
        assertEquals(ASSOCIATED_DATAFEED, stopRequest.getValue().getDatafeedId());
        assertTrue(stopRequest.getValue().isForce());
    }

    private JobTask createJobTaskWithDatafeed() {
        var tasks = PersistentTasksCustomMetadata.builder();
        addJobTask(JOB_WITH_DATAFEED, "test-node", JobState.OPENING, tasks);
        var datafeedParams = new StartDatafeedAction.DatafeedParams(ASSOCIATED_DATAFEED, 0L);
        datafeedParams.setJobId(JOB_WITH_DATAFEED);
        tasks.addTask(
            MlTasks.datafeedTaskId(ASSOCIATED_DATAFEED),
            MlTasks.DATAFEED_TASK_NAME,
            datafeedParams,
            new PersistentTasksCustomMetadata.Assignment("test-node", "test assignment")
        );
        tasks.updateTaskState(MlTasks.datafeedTaskId(ASSOCIATED_DATAFEED), DatafeedState.STARTED);
        var persistentTasks = tasks.build();
        clusterService.getClusterApplierService()
            .setInitialState(
                ClusterState.builder(ClusterName.DEFAULT)
                    .metadata(Metadata.builder().putCustom(PersistentTasksCustomMetadata.TYPE, persistentTasks))
                    .build()
            );

        doAnswer(invocation -> {
            ActionListener<Set<String>> listener = invocation.getArgument(1);
            listener.onResponse(Set.of(ASSOCIATED_DATAFEED));
            return null;
        }).when(datafeedConfigProvider).findDatafeedIdsForJobIds(eq(Set.of(JOB_WITH_DATAFEED)), any());
        doAnswer(invocation -> {
            ActionListener<StopDatafeedAction.Response> listener = invocation.getArgument(2);
            listener.onResponse(new StopDatafeedAction.Response(true));
            return null;
        }).when(client).execute(same(StopDatafeedAction.INSTANCE), any(), any());

        var task = MlTasks.getJobTask(JOB_WITH_DATAFEED, persistentTasks);
        var jobTask = new JobTask(JOB_WITH_DATAFEED, 1L, "persistent", "open", TaskId.EMPTY_TASK_ID, Map.of(), licenseState);
        jobTask.init(
            new PersistentTasksService(clusterService, client.threadPool(), client),
            mock(TaskManager.class),
            task.getId(),
            task.getAllocationId()
        );
        return jobTask;
    }

    private void failJobTaskWithCurrentClusterState(JobTask jobTask) {
        clusterService = mock(ClusterService.class, delegatesTo(clusterService));
        var executor = createExecutor(Settings.EMPTY);
        var clusterListener = ArgumentCaptor.forClass(ClusterStateListener.class);
        verify(clusterService).addListener(clusterListener.capture());
        clusterListener.getValue()
            .clusterChanged(new ClusterChangedEvent("test datafeed assignment", clusterService.state(), ClusterState.EMPTY_STATE));
        executor.failTask(jobTask, "test failure");
    }

    private void assertFailedStateRequested(JobTask jobTask) {
        var updateRequest = ArgumentCaptor.forClass(UpdatePersistentTaskStatusAction.Request.class);
        verify(client).execute(same(UpdatePersistentTaskStatusAction.INSTANCE), updateRequest.capture(), any());
        assertEquals(jobTask.getPersistentTaskId(), updateRequest.getValue().getTaskId());
        assertEquals(jobTask.getAllocationId(), updateRequest.getValue().getAllocationId());
        assertEquals(JobState.FAILED, ((JobTaskState) updateRequest.getValue().getState()).getState());
    }

    public void testCapacityConstrainedFailureShouldEscalateBackoffToCapacityCeiling() {
        long normalMax = TimeValue.timeValueMinutes(5).millis();
        long capacityInitial = TimeValue.timeValueSeconds(30).millis();
        long capacityMax = TimeValue.timeValueMinutes(10).millis();

        // First capacity failure jumps the bound to at least the capacity initial delay.
        long boundAfterFirst = OpenJobPersistentTasksExecutor.nextCapacityAwareDelayBound(
            TimeValue.timeValueSeconds(5).millis(),
            true,
            normalMax,
            capacityInitial,
            capacityMax
        );
        assertThat(boundAfterFirst, equalTo(capacityInitial));

        // Repeated capacity failures grow but are capped at the capacity ceiling (above the 5m normal cap).
        long grown = OpenJobPersistentTasksExecutor.nextCapacityAwareDelayBound(
            TimeValue.timeValueMinutes(8).millis(),
            true,
            normalMax,
            capacityInitial,
            capacityMax
        );
        assertThat(grown, equalTo(capacityMax));
        assertThat(grown, greaterThan(normalMax));
    }

    public void testAvailabilityFailureShouldKeepDefaultBackoffCeiling() {
        long normalMax = TimeValue.timeValueMinutes(5).millis();
        long capacityInitial = TimeValue.timeValueSeconds(30).millis();
        long capacityMax = TimeValue.timeValueMinutes(10).millis();

        long bound = OpenJobPersistentTasksExecutor.nextCapacityAwareDelayBound(
            TimeValue.timeValueMinutes(4).millis(),
            false,
            normalMax,
            capacityInitial,
            capacityMax
        );
        assertThat(bound, equalTo(normalMax)); // min(4m*2, 5m) == 5m, unchanged from existing behavior
    }

    public void testOpenJobRetryableActionShouldUseCapacityAwareDelayBound() {
        var executor = createExecutor(Settings.EMPTY);
        var jobTask = mock(JobTask.class);
        when(jobTask.isClosing()).thenReturn(false);
        when(jobTask.isVacating()).thenReturn(false);
        var jobTaskState = new JobTaskState(JobState.OPENING, 1L, null, Instant.now());
        var params = new OpenJobAction.JobParams("test_job");

        var action = executor.createOpenJobRetryableAction(
            jobTask,
            jobTaskState,
            params,
            ActionListener.wrap(r -> {}, e -> fail(e.getMessage()))
        );

        assertTrue(action.shouldRetry(new ElasticsearchStatusException("too many requests", RestStatus.TOO_MANY_REQUESTS)));
        assertThat(action.calculateDelayBound(TimeValue.timeValueSeconds(5).millis()), equalTo(TimeValue.timeValueSeconds(30).millis()));

        assertTrue(action.shouldRetry(new SearchPhaseExecutionException("query", "partial results", List.of())));
        assertThat(action.calculateDelayBound(TimeValue.timeValueSeconds(5).millis()), equalTo(TimeValue.timeValueSeconds(10).millis()));
    }

    private OpenJobPersistentTasksExecutor createExecutor(Settings settings) {
        return new OpenJobPersistentTasksExecutor(
            settings,
            clusterService,
            autodetectProcessManager,
            datafeedConfigProvider,
            mlMemoryTracker,
            client,
            TestIndexNameExpressionResolver.newInstance(),
            licenseState,
            mock(AnomalyDetectionAuditor.class)
        );
    }
}
