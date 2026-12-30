/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex.management;

import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ClusterAdminClient;
import org.elasticsearch.index.reindex.ReindexAction;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskInfo;
import org.elasticsearch.tasks.TaskResult;
import org.elasticsearch.tasks.TaskResultsService;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.test.ESTestCase.assertThat;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

final class ReindexRelocationTestUtils {

    private ReindexRelocationTestUtils() {}

    /// Unadjusted means the task info is read straight from the tasks API, without rewriting it to show the original task's ID and
    /// start time.
    static TaskInfo getSingleUnadjustedReindexTaskInfo(ClusterAdminClient clusterAdmin) {
        final List<TaskInfo> tasks = clusterAdmin.prepareListTasks()
            .setActions(ReindexAction.NAME)
            .get()
            .getTasks()
            .stream()
            .filter(t -> t.parentTaskId().isSet() == false)
            .toList();
        assertThat("exactly one reindex task running", tasks, hasSize(1));
        return tasks.getFirst();
    }

    /// Refreshes the `.tasks` index and reads the task result recorded there for `taskId`. Callers must make sure the index's
    /// primary shard is allocated first.
    static TaskResult readTaskResultFromTasksIndex(Client client, TaskId taskId) {
        assertNoFailures(client.admin().indices().prepareRefresh(TaskResultsService.TASK_INDEX).get());
        final GetResponse response = client.prepareGet(TaskResultsService.TASK_INDEX, taskId.toString()).get();
        assertThat("task [" + taskId + "] should be recorded in .tasks", response.isExists(), is(true));
        try (
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(XContentParserConfiguration.EMPTY, response.getSourceAsString())
        ) {
            return TaskResult.PARSER.apply(parser, null);
        } catch (IOException e) {
            throw new AssertionError("failed to parse task result from .tasks index", e);
        }
    }
}
