/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.repositories.blobstore.testkit.analyze;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.BlobStore;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.OptionalBytesReference;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayDeque;
import java.util.Map;

import static org.elasticsearch.repositories.blobstore.testkit.analyze.ContendedRegisterAnalyzeAction.REGISTER_CONTENTION_BACKOFF_THRESHOLD;
import static org.elasticsearch.repositories.blobstore.testkit.analyze.ContendedRegisterAnalyzeAction.REGISTER_CONTENTION_MAX_BACKOFF;
import static org.elasticsearch.repositories.blobstore.testkit.analyze.ContendedRegisterAnalyzeAction.bytesFromLong;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ContendedRegisterAnalyzeActionTests extends ESTestCase {

    public void testBacksOffUntilRegisterAdvances() {
        final var taskQueue = new DeterministicTaskQueue();
        final var threshold = TimeValue.timeValueMillis(25);
        final var maxBackoff = TimeValue.timeValueMillis(7);
        final var settings = Settings.builder()
            .put(REGISTER_CONTENTION_BACKOFF_THRESHOLD.getKey(), threshold)
            .put(REGISTER_CONTENTION_MAX_BACKOFF.getKey(), maxBackoff)
            .build();

        // Connect the real action to the deterministic scheduler without a cluster, and control when each storage call completes.
        final var transportService = mock(TransportService.class);
        when(transportService.getThreadPool()).thenReturn(taskQueue.getThreadPool());
        final var repositoryService = mock(RepositoriesService.class);
        final var repository = mock(BlobStoreRepository.class);
        final var blobStore = mock(BlobStore.class);
        final var blobContainer = mock(BlobContainer.class);
        when(repositoryService.repository("repository")).thenReturn(repository);
        when(repository.basePath()).thenReturn(BlobPath.EMPTY);
        when(repository.blobStore()).thenReturn(blobStore);
        when(blobStore.blobContainer(any())).thenReturn(blobContainer);

        doAnswer(invocation -> {
            invocation.<ActionListener<OptionalBytesReference>>getArgument(2).onResponse(OptionalBytesReference.of(BytesArray.EMPTY));
            return null;
        }).when(blobContainer).getRegister(eq(OperationPurpose.REPOSITORY_ANALYSIS), eq("register"), any());
        final var pendingAttempts = new ArrayDeque<ActionListener<OptionalBytesReference>>();
        doAnswer(invocation -> {
            pendingAttempts.add(invocation.getArgument(4));
            return null;
        }).when(blobContainer).compareAndExchangeRegister(eq(OperationPurpose.REPOSITORY_ANALYSIS), eq("register"), any(), any(), any());

        final var action = new ContendedRegisterAnalyzeAction(transportService, settings, ActionFilters.EMPTY, repositoryService);
        final var request = new ContendedRegisterAnalyzeAction.Request("repository", "analysis", "register", 3, 4);
        final var result = new PlainActionFuture<ActionResponse.Empty>();
        action.doExecute(
            request.createTask(1, "transport", ContendedRegisterAnalyzeAction.NAME, TaskId.EMPTY_TASK_ID, Map.of()),
            request,
            result
        );

        taskQueue.scheduleAtAndRunUpTo(threshold.millis() - 1, () -> {});
        pendingAttempts.remove().onResponse(OptionalBytesReference.MISSING);
        assertTrue(taskQueue.hasRunnableTasks());
        assertFalse(taskQueue.hasDeferredTasks());
        taskQueue.runAllRunnableTasks();

        taskQueue.scheduleAtAndRunUpTo(threshold.millis(), () -> {});
        pendingAttempts.remove().onResponse(OptionalBytesReference.MISSING);
        assertFalse(taskQueue.hasRunnableTasks());
        assertTrue(taskQueue.hasDeferredTasks());
        taskQueue.advanceTime();
        final long backoffMillis = taskQueue.getCurrentTimeMillis() - threshold.millis();
        assertThat(backoffMillis, greaterThanOrEqualTo(1L));
        assertThat(backoffMillis, lessThanOrEqualTo(maxBackoff.millis()));
        taskQueue.runAllRunnableTasks();

        final var advancedWitness = OptionalBytesReference.of(bytesFromLong(1));
        pendingAttempts.remove().onResponse(advancedWitness);
        taskQueue.runAllRunnableTasks();
        pendingAttempts.remove().onResponse(OptionalBytesReference.MISSING);
        assertTrue(taskQueue.hasRunnableTasks());
        assertFalse(taskQueue.hasDeferredTasks());
        taskQueue.runAllRunnableTasks();

        pendingAttempts.remove().onResponse(advancedWitness);
        assertTrue(result.isDone());
        assertSame(ActionResponse.Empty.INSTANCE, result.actionGet());
        assertTrue(pendingAttempts.isEmpty());
        assertFalse(taskQueue.hasAnyTasks());
    }
}
