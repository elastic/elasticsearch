/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.search.stats.CoordinatorSearchLoad;
import org.elasticsearch.index.search.stats.SearchStatsSettings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.scheduling.CoordinatorQueryLoad;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;

public class SearchTaskTests extends ESSingleNodeTestCase {

    /**
     * An {@code _msearch} response listener starts the next search on the pool task that completed the previous one: the task is
     * then charged to the indices of the next search, not to those of the search that just completed.
     */
    public void testASearchStartedByTheCompletionOfAnotherIsChargedToItsOwnIndices() throws Exception {
        CoordinatorSearchLoad node = new CoordinatorSearchLoad(
            new SearchStatsSettings(ClusterSettings.createBuiltInClusterSettings(Settings.EMPTY))
        );
        SearchTask firstTask = searchTask(node, new Index("first", "first-uuid"));
        SearchTask secondTask = searchTask(node, new Index("second", "second-uuid"));
        Executor executor = getInstanceFromNode(ThreadPool.class).executor(ThreadPool.Names.SEARCH);

        PlainActionFuture<List<TaskLoadAttribution.Target>> targets = new PlainActionFuture<>();
        executor.execute(ActionRunnable.supply(targets, () -> {
            firstTask.attributeCoordinatorLoad();
            TaskLoadAttribution.Target whileRunning = TaskLoadAttribution.target();
            firstTask.completeCoordinatorLoad();
            TaskLoadAttribution.Target afterCompleted = TaskLoadAttribution.target();
            // the listener of the first search starts the second one on the same thread
            secondTask.attributeCoordinatorLoad();
            return Arrays.asList(whileRunning, afterCompleted, TaskLoadAttribution.target());
        }));

        List<TaskLoadAttribution.Target> seen = targets.get();
        assertSame(firstTask.coordinatorLoad(), seen.get(0));
        assertNull(seen.get(1));
        assertSame(secondTask.coordinatorLoad(), seen.get(2));
    }

    private static SearchTask searchTask(CoordinatorSearchLoad node, Index index) {
        SearchTask task = new SearchTask(1, "type", "action", () -> "description", TaskId.EMPTY_TASK_ID, Map.of());
        CoordinatorQueryLoad load = task.coordinatorLoadIfUnset(() -> new CoordinatorQueryLoad(node));
        load.setShards(List.of(new ShardId(index, 0)), 0);
        return task;
    }
}
