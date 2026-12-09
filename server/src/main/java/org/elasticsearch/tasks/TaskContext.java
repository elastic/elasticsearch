/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.tasks;

import org.elasticsearch.core.Nullable;

import java.util.Map;

/**
 * Identifies the {@link Task} a thread works on behalf of, as kept in the thread context under {@link Task#TASK_CONTEXT}.
 * <p>
 * Thread contexts are captured by listeners and background work and may outlive the task by far. Rather than the task, which may
 * hold on to large state such as partial results, they therefore keep this object, which only holds what identifies the task.
 */
public final class TaskContext {

    private final long id;
    private final String action;
    private final TaskId parentTaskId;
    private final Map<String, String> headers;

    /**
     * See {@link #getProfilerState()}.
     */
    private Object profilerState;

    TaskContext(long id, String action, TaskId parentTaskId, Map<String, String> headers) {
        this.id = id;
        this.action = action;
        this.parentTaskId = parentTaskId;
        this.headers = headers;
    }

    /**
     * The id of the task, unique on the node that registered it.
     */
    public long getId() {
        return id;
    }

    public String getAction() {
        return action;
    }

    public TaskId getParentTaskId() {
        return parentTaskId;
    }

    /**
     * See {@link Task#getHeader(String)}.
     */
    @Nullable
    public String getHeader(String header) {
        return headers.get(header);
    }

    Map<String, String> headers() {
        return headers;
    }

    /**
     * State a profiler integration keeps for the task while profiling, such as the label attached to the work done for the task,
     * kept here because it is needed on every switch of a thread to the task. {@code null} if the task was not seen while profiling.
     * Not volatile: the integration must cope with racing threads each creating the state.
     */
    @Nullable
    public Object getProfilerState() {
        return profilerState;
    }

    public void setProfilerState(Object profilerState) {
        this.profilerState = profilerState;
    }
}
