/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.profiler.spans;

import one.profiler.Recording;

import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskContext;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class TaskSpanRecorderTests extends ESTestCase {

    private final Map<Long, Task> localTasks = new HashMap<>();
    private final TaskSpanRecorder recorder = new TaskSpanRecorder("node-1", localTasks::get);

    public void testTagOfRootTaskOfRestRequest() {
        Task task = new Task(
            7,
            "transport",
            "indices:data/read/esql",
            "",
            TaskId.EMPTY_TASK_ID,
            Map.of(Task.REST_ROUTE, "POST /_query", Task.REST_REQUEST_ID, "abc-42", Task.TRACE_ID, "0af7651916cd43dd8448eb211c80319c")
        );
        assertThat(
            recorder.tag(task.getTaskContext()),
            equalTo("rest=POST /_query;req=abc-42;action=indices:data/read/esql;task=node-1:7;trace=0af7651916cd43dd8448eb211c80319c")
        );
    }

    public void testTagOfChildTaskWithoutRestRequest() {
        Task task = new Task(8, "transport", "indices:data/read/esql/data", "", new TaskId("node-2", 3), Map.of());
        assertThat(recorder.tag(task.getTaskContext()), equalTo("action=indices:data/read/esql/data;task=node-1:8;parent=node-2:3"));
    }

    public void testTagValuesArePercentEncoded() {
        Task task = new Task(
            9,
            "transport",
            "indices:data/read/search",
            "",
            TaskId.EMPTY_TASK_ID,
            Map.of(Task.REST_ROUTE, "GET /a;b", Task.REST_REQUEST_ID, "x=1%")
        );
        assertThat(
            recorder.tag(task.getTaskContext()),
            equalTo("rest=GET /a%3Bb;req=x%3D1%25;action=indices:data/read/search;task=node-1:9")
        );
    }

    /**
     * Without an attached async-profiler, spans are not recorded and switching tasks must not fail.
     */
    public void testNoopWithoutProfiler() {
        assertThat(Recording.state(), equalTo(Recording.UNAVAILABLE));
        Task task = new Task(9, "transport", "cluster:monitor/main", "", TaskId.EMPTY_TASK_ID, Map.of());
        recorder.onAdded(task);
        recorder.onTaskContextChanged(task.getTaskContext());
        recorder.onTaskContextChanged(null);
        recorder.onRemoved(task);
        assertNull("state is only kept while recording", task.getTaskContext().getProfilerState());
    }

    public void testTagIsCachedInTaskContext() {
        TaskContext task = new Task(10, "transport", "indices:data/read/esql", "", TaskId.EMPTY_TASK_ID, Map.of()).getTaskContext();
        String tag = recorder.cachedTag(task);
        assertThat(tag, equalTo("action=indices:data/read/esql;task=node-1:10"));
        assertSame(tag, TaskSpanRecorder.taskState(task).tag);
        assertSame(tag, recorder.cachedTag(task));
    }

    /**
     * Only tasks with subtasks on this node record their registration without having been the task of a thread context, and their
     * tag is not built before it is needed.
     */
    public void testRegistrationIsRecordedForTasksWithLocalSubtasks() {
        Task parent = new Task(11, "transport", "esql_compute_group", "", TaskId.EMPTY_TASK_ID, Map.of());
        localTasks.put(parent.getId(), parent);
        recorder.onAdded(parent.getTaskContext(), 100);
        Task child = new Task(12, "transport", "internal:data/read/esql/exchange", "", new TaskId("node-1", 11), Map.of());
        localTasks.put(child.getId(), child);
        recorder.onAdded(child.getTaskContext(), 200);

        TaskSpanRecorder.TaskState parentState = TaskSpanRecorder.taskState(parent.getTaskContext());
        assertThat(parentState.registeredAt, equalTo(100L));
        assertTrue(parentState.recordsRegistration());
        TaskSpanRecorder.TaskState childState = TaskSpanRecorder.taskState(child.getTaskContext());
        assertThat(childState.registeredAt, equalTo(200L));
        assertFalse(childState.recordsRegistration());
        assertNull(childState.tag);
    }

    public void testSubtasksOnOtherNodesAreNotNoticed() {
        Task parent = new Task(13, "transport", "esql_compute_group", "", TaskId.EMPTY_TASK_ID, Map.of());
        localTasks.put(parent.getId(), parent);
        recorder.onAdded(parent.getTaskContext(), 100);
        Task child = new Task(14, "transport", "indices:data/read/esql/data", "", new TaskId("node-2", 13), Map.of());
        recorder.onAdded(child.getTaskContext(), 200);
        assertFalse(TaskSpanRecorder.taskState(parent.getTaskContext()).recordsRegistration());
    }
}
