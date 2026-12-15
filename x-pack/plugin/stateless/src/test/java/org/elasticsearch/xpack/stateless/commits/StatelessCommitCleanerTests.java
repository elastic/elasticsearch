/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;

import java.util.Set;

import static org.elasticsearch.xpack.stateless.commits.StatelessCommitCleaner.DELETED_INDEX_BLOB_DELETION_DELAY_SETTING;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class StatelessCommitCleanerTests extends ESTestCase {

    public void testDeletesCommitOfDeletedIndexAfterDeletionDelay() {
        final var deletionDelay = TimeValue.timeValueSeconds(between(1, 60));
        final var taskQueue = new DeterministicTaskQueue();
        final var objectStoreService = mock(ObjectStoreService.class);
        final var consistencyService = mock(StatelessClusterConsistencyService.class);
        // The cluster state does not contain the index of the commit
        when(consistencyService.state()).thenReturn(ClusterState.builder(ClusterName.DEFAULT).build());
        doAnswer(invocation -> {
            invocation.<ActionListener<Void>>getArgument(0).onResponse(null);
            return null;
        }).when(consistencyService).delayedEnsureClusterStateConsistentWithRootBlob(any());
        final var cleaner = new StatelessCommitCleaner(
            consistencyService,
            taskQueue.getThreadPool(),
            objectStoreService,
            new ClusterSettings(
                Settings.builder().put(DELETED_INDEX_BLOB_DELETION_DELAY_SETTING.getKey(), deletionDelay).build(),
                Set.of(DELETED_INDEX_BLOB_DELETION_DELAY_SETTING)
            )
        );
        final var commit = new StaleCompoundCommit(
            new ShardId(new Index("index", "_na_"), 0),
            new PrimaryTermAndGeneration(1, randomLongBetween(1, 100)),
            1
        );

        cleaner.deleteCommit(commit);
        taskQueue.runAllRunnableTasks();
        verify(objectStoreService, never()).asyncDeleteShardFile(any());
        assertThat(cleaner.getDelayedDeletesOfDeletedIndices(), equalTo(1));

        taskQueue.runAllTasksInTimeOrder();
        assertThat(taskQueue.getCurrentTimeMillis(), equalTo(deletionDelay.millis()));
        verify(objectStoreService).asyncDeleteShardFile(commit);
        assertFalse(cleaner.hasPendingDeletes());
    }
}
