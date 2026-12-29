/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.search.stats.CoordinatorSearchLoad;
import org.elasticsearch.index.search.stats.SearchStatsSettings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.scheduling.CoordinatorQueryLoad;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;

import static org.hamcrest.Matchers.greaterThan;

public class SearchTaskTests extends ESSingleNodeTestCase {

    /**
     * An {@code _msearch} response listener starts the next search on the pool task that completed the previous one: its work is
     * charged to its own indices, not to those of the search that just completed.
     */
    public void testASearchStartedByTheCompletionOfAnotherIsChargedToItsOwnIndices() throws Exception {
        CoordinatorSearchLoad node = new CoordinatorSearchLoad(
            new SearchStatsSettings(ClusterSettings.createBuiltInClusterSettings(Settings.EMPTY))
        );
        Index first = new Index("first", "first-uuid");
        Index second = new Index("second", "second-uuid");
        SearchTask firstTask = searchTask(node, first);
        SearchTask secondTask = searchTask(node, second);
        Executor executor = getInstanceFromNode(ThreadPool.class).executor(ThreadPool.Names.SEARCH);

        PlainActionFuture<Void> done = new PlainActionFuture<>();
        executor.execute(() -> {
            try {
                firstTask.attributeCoordinatorLoad();
                firstTask.completeCoordinatorLoad();
                // the listener of the first search starts the second one on the same thread
                secondTask.attributeCoordinatorLoad();
                secondTask.completeCoordinatorLoad();
                done.onResponse(null);
            } catch (Exception e) {
                done.onFailure(e);
            }
        });
        done.get();

        assertBusy(() -> {
            Map<Index, ?> byIndex = node.stats();
            assertTrue("the second search is charged: " + byIndex, byIndex.containsKey(second));
            assertThat(node.stats().get(second).getCoordinatorLoadRate(), greaterThan(0.0));
        });
    }

    private static SearchTask searchTask(CoordinatorSearchLoad node, Index index) {
        SearchTask task = new SearchTask(1, "type", "action", () -> "description", TaskId.EMPTY_TASK_ID, Map.of());
        CoordinatorQueryLoad load = task.coordinatorLoadIfUnset(() -> new CoordinatorQueryLoad(node));
        load.setShards(List.of(new ShardId(index, 0)), 0);
        return task;
    }
}
