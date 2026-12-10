/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.tasks;

import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;

import java.util.Map;

/**
 * Identifies the {@link Task} a thread works on behalf of, as kept in the thread context under {@link Task#TASK_CONTEXT}.
 * <p>
 * Thread contexts are captured by listeners and background work and may outlive the task by far. Rather than the task, which may
 * hold on to large state such as partial results, they therefore keep this object, which only holds what identifies the task.
 */
public final class TaskContext {

    /**
     * The REST request that caused the work for a task.
     *
     * @param route     method and route pattern of the request, e.g. {@code POST /{index}/_search}
     * @param requestId id of the request, unique across nodes. It ties together all tasks of the request on the node that received
     *                  it, including tasks that are registered without a parent task.
     */
    public record RestOrigin(String route, String requestId) {}

    // RestRequest ids are only unique within a JVM, the prefix makes RestOrigin#requestId unique across nodes
    private static final String REST_REQUEST_ID_PREFIX = UUIDs.randomBase64UUID() + "-";

    /**
     * Records the REST request that the work in the given thread context is done for, as {@link Task#REST_ORIGIN}, unless the
     * context already has one. Tasks registered in this context and the contexts derived from it then carry it as their
     * {@link #getRestOrigin()}.
     */
    public static void storeRestOrigin(ThreadContext threadContext, String method, String route, long requestId) {
        if (threadContext.getTransient(Task.REST_ORIGIN) == null) {
            threadContext.putTransient(Task.REST_ORIGIN, new RestOrigin(method + " " + route, REST_REQUEST_ID_PREFIX + requestId));
        }
    }

    private final long id;
    private final String action;
    private final TaskId parentTaskId;
    private final Map<String, String> headers;

    /**
     * See {@link #getRestOrigin()}. Set at registration, before the task is handed to other threads.
     */
    private RestOrigin restOrigin;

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
     * The REST request the task was registered for, {@code null} if the task was not registered on the node that received the REST
     * request, or not on behalf of a REST request at all.
     */
    @Nullable
    public RestOrigin getRestOrigin() {
        return restOrigin;
    }

    /**
     * Set by the {@link TaskManager} when registering the task, from {@link Task#REST_ORIGIN} in the thread context.
     */
    public void setRestOrigin(@Nullable RestOrigin restOrigin) {
        this.restOrigin = restOrigin;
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
