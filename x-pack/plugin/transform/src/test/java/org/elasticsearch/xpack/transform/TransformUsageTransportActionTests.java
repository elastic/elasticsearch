/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.transform;

import org.elasticsearch.persistent.PersistentTasksCustomMetadata.Assignment;
import org.elasticsearch.persistent.PersistentTasksCustomMetadata.PersistentTask;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.indexing.IndexerState;
import org.elasticsearch.xpack.core.transform.TransformConfigVersion;
import org.elasticsearch.xpack.core.transform.TransformField;
import org.elasticsearch.xpack.core.transform.transforms.TransformState;
import org.elasticsearch.xpack.core.transform.transforms.TransformTaskParams;
import org.elasticsearch.xpack.core.transform.transforms.TransformTaskState;

import java.util.List;

import static org.hamcrest.Matchers.equalTo;

public class TransformUsageTransportActionTests extends ESTestCase {

    public void testCountMissingCredentials() {
        var tasks = List.<PersistentTask<?>>of(task("a", true), task("b", false), task("c", true), taskWithoutState("d"));
        assertThat(TransformUsageTransportAction.countMissingCredentials(tasks), equalTo(2L));
    }

    public void testCountMissingCredentialsWithNoTasks() {
        assertThat(TransformUsageTransportAction.countMissingCredentials(List.of()), equalTo(0L));
    }

    private static PersistentTask<?> task(String id, boolean missingCredentials) {
        var state = new TransformState(
            TransformTaskState.STARTED,
            IndexerState.STARTED,
            null,
            0,
            null,
            null,
            null,
            false,
            null,
            missingCredentials
        );
        return new PersistentTask<>(taskWithoutState(id), state);
    }

    private static PersistentTask<TransformTaskParams> taskWithoutState(String id) {
        return new PersistentTask<>(
            id,
            TransformField.TASK_NAME,
            new TransformTaskParams(id, TransformConfigVersion.CURRENT, null, false),
            1,
            new Assignment("node", "")
        );
    }
}
