/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex.management;

import org.elasticsearch.client.internal.ClusterAdminClient;
import org.elasticsearch.index.reindex.ReindexAction;
import org.elasticsearch.tasks.TaskInfo;

import java.util.List;

import static org.elasticsearch.test.ESTestCase.assertThat;
import static org.hamcrest.Matchers.hasSize;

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
}
