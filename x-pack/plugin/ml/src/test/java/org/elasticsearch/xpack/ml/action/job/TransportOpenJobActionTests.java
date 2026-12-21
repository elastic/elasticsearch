/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.action.job;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.license.MockLicenseState;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata.Assignment;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata.PersistentTask;
import org.elasticsearch.persistent.PersistentTasksService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockUtils;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.ml.MachineLearningField;
import org.elasticsearch.xpack.core.ml.MlTasks;
import org.elasticsearch.xpack.core.ml.action.NodeAcknowledgedResponse;
import org.elasticsearch.xpack.core.ml.action.OpenJobAction;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.config.JobState;
import org.elasticsearch.xpack.core.ml.job.config.JobTaskState;
import org.elasticsearch.xpack.ml.job.persistence.JobConfigProvider;
import org.elasticsearch.xpack.ml.process.MlMemoryTracker;

import java.time.Instant;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.core.ml.job.config.JobTests.buildJobBuilder;
import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TransportOpenJobActionTests extends ESTestCase {

    private static final String JOB_ID = "job-to-open";
    private static final String TASK_ID = MlTasks.jobTaskId(JOB_ID);
    private static final String FAILED_ASSIGNMENT_EXPLANATION = "Job is in the failed state. Force close and reopen the job.";

    private final PersistentTasksService persistentTasksService = mock(PersistentTasksService.class);

    public void testUnassignedFailedJobShouldReportFailureWithoutRemovingTask() {
        var failure = openJobAfterObserving(JobState.FAILED, "autodetect stopped", new Assignment(null, FAILED_ASSIGNMENT_EXPLANATION));

        verify(persistentTasksService, never()).sendRemoveRequest(any(), any(), any());
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR, failure.status());
        assertThat(failure.getMessage(), containsString("autodetect stopped"));
        assertThat(failure.getMessage(), containsString("Force close and reopen the job."));
    }

    public void testUnassignedOpeningJobShouldCancelTask() {
        var failure = openJobAfterObserving(JobState.OPENING, null, new Assignment(null, "no eligible ML nodes"));

        verify(persistentTasksService).sendRemoveRequest(eq(TASK_ID), any(), any());
        assertThat(failure.getMessage(), containsString("no ML nodes with sufficient capacity were found"));
    }

    private ElasticsearchException openJobAfterObserving(JobState state, String reason, Assignment assignment) {
        var threadPool = mock(ThreadPool.class);
        var licenseState = mock(MockLicenseState.class);
        when(licenseState.isAllowed(MachineLearningField.ML_API_FEATURE)).thenReturn(true);
        var jobConfigProvider = mock(JobConfigProvider.class);
        doAnswer(invocation -> {
            ActionListener<Job.Builder> listener = invocation.getArgument(2);
            listener.onResponse(buildJobBuilder(JOB_ID));
            return null;
        }).when(jobConfigProvider).getJob(eq(JOB_ID), isNull(), any());
        var memoryTracker = mock(MlMemoryTracker.class);
        doAnswer(invocation -> {
            ActionListener<Long> listener = invocation.getArgument(1);
            listener.onResponse(1L);
            return null;
        }).when(memoryTracker).refreshAnomalyDetectorJobMemoryAndAllOthers(eq(JOB_ID), any());
        var action = new TransportOpenJobAction(
            MockUtils.setupTransportServiceWithThreadpoolExecutor(threadPool),
            threadPool,
            licenseState,
            mock(ClusterService.class),
            persistentTasksService,
            mock(ActionFilters.class),
            jobConfigProvider,
            memoryTracker,
            mock(Client.class)
        );
        var request = new OpenJobAction.Request(JOB_ID);
        request.masterNodeTimeout(TimeValue.THIRTY_SECONDS);
        var initial = new PersistentTask<>(TASK_ID, MlTasks.JOB_TASK_NAME, request.getJobParams(), 1L, new Assignment("ml-node", ""));
        var jobState = new JobTaskState(state, initial.getAllocationId(), reason, Instant.EPOCH);
        var observed = new PersistentTask<>(new PersistentTask<>(initial, jobState), 2L, assignment);

        doAnswer(invocation -> {
            ActionListener<PersistentTask<OpenJobAction.JobParams>> listener = invocation.getArgument(4);
            listener.onResponse(initial);
            return null;
        }).when(persistentTasksService)
            .sendStartRequest(eq(TASK_ID), eq(MlTasks.JOB_TASK_NAME), any(OpenJobAction.JobParams.class), any(), any());
        doAnswer(invocation -> {
            Predicate<PersistentTask<?>> predicate = invocation.getArgument(1);
            PersistentTasksService.WaitForPersistentTaskListener<OpenJobAction.JobParams> listener = invocation.getArgument(3);
            assertTrue(predicate.test(observed));
            listener.onResponse(observed);
            return null;
        }).when(persistentTasksService).waitForPersistentTaskCondition(eq(TASK_ID), any(), any(), any());
        doAnswer(invocation -> {
            ActionListener<PersistentTask<?>> listener = invocation.getArgument(2);
            listener.onResponse(observed);
            return null;
        }).when(persistentTasksService).sendRemoveRequest(eq(TASK_ID), any(), any());

        return safeAwaitFailure(
            ElasticsearchException.class,
            NodeAcknowledgedResponse.class,
            listener -> action.masterOperation(null, request, ClusterState.EMPTY_STATE, listener)
        );
    }
}
