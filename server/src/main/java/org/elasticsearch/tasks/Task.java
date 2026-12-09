/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.tasks;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.io.stream.NamedWriteable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.telemetry.tracing.Traceable;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.ToXContentObject;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * Current task information
 */
public class Task implements Traceable {

    /**
     * The request header to mark tasks with specific ids
     */
    public static final String X_OPAQUE_ID_HTTP_HEADER = "X-Opaque-Id";

    /**
     * A request header that indicates the origin of the request from Elastic stack. The value will stored in ThreadContext
     * and emitted to ES logs
     */
    public static final String X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER = "X-elastic-product-origin";

    public static final String X_ELASTIC_PROJECT_ID_HTTP_HEADER = "X-Elastic-Project-Id";

    /**
     * The request header which is contained in HTTP request. We parse trace.id from it and store it in thread context.
     * TRACE_PARENT once parsed in RestController.tryAllHandler is not preserved
     * has to be declared as a header copied over from http request.
     * May also be used internally when APM is enabled.
     * https://www.w3.org/TR/trace-context-1/#traceparent-header
     */
    public static final String TRACE_PARENT_HTTP_HEADER = "traceparent";

    /**
     * Parsed part of traceparent. It is stored in thread context and emitted in logs.
     * Has to be declared as a header copied over for tasks.
     */
    public static final String TRACE_ID = "trace.id";

    /**
     * Optional request header carrying vendor-specific trace information.
     * https://www.w3.org/TR/trace-context-1/#tracestate-header
     */
    public static final String TRACE_STATE = "tracestate";

    /**
     * Optional transient header allowing to override the start time of the root trace.
     * This is discarded when creating a new trace context once an APM trace context exists.
     */
    public static final String TRACE_START_TIME = "trace.starttime";

    /**
     * Used internally to pass the apm trace context between the nodes
     */
    public static final String APM_TRACE_CONTEXT = "apm.local.context";

    public static final String PARENT_TRACE_PARENT_HEADER = "parent_" + Task.TRACE_PARENT_HTTP_HEADER;

    public static final String PARENT_TRACE_STATE = "parent_" + Task.TRACE_STATE;

    public static final String PARENT_APM_TRACE_CONTEXT = "parent_" + Task.APM_TRACE_CONTEXT;

    /**
     * Request header holding the REST route (method and path pattern, e.g. {@code POST /{index}/_search}) of the REST request that
     * caused the current work. It is set by the {@link org.elasticsearch.rest.RestController} and propagated along with the
     * thread context, including to other nodes, so tasks can be attributed to the REST endpoint that owns them.
     */
    public static final String REST_ROUTE = "rest.route";

    /**
     * Request header holding an id of the REST request that caused the current work, unique across nodes. Like {@link #REST_ROUTE},
     * it is set by the {@link org.elasticsearch.rest.RestController} and propagated along with the thread context. It ties together
     * all tasks of a REST request, including tasks that are registered without a parent task.
     */
    public static final String REST_REQUEST_ID = "rest.request_id";

    /**
     * Transient header holding the {@link TaskContext} of the task the current thread is working on behalf of. Set when a task is
     * registered, see
     * {@link org.elasticsearch.common.util.concurrent.ThreadContext#setTaskContextListener}.
     */
    public static final String TASK_CONTEXT = "task.context";

    public static final String PARENT_TASK_CONTEXT = "parent_" + Task.TASK_CONTEXT;

    public static final Set<String> HEADERS_TO_COPY = Set.of(
        X_OPAQUE_ID_HTTP_HEADER,
        TRACE_PARENT_HTTP_HEADER,
        TRACE_ID,
        X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER,
        X_ELASTIC_PROJECT_ID_HTTP_HEADER,
        REST_ROUTE,
        REST_REQUEST_ID
    );

    /**
     * Holds the id, action, parent task and headers.
     */
    private final TaskContext context;

    private final String type;

    private final String description;

    /**
     * The task's start time as a wall clock time since epoch ({@link System#currentTimeMillis()} style).
     */
    protected final long startTime;

    /**
     * The task's start time as a relative time ({@link System#nanoTime()} style).
     */
    private final long startTimeNanos;

    public Task(long id, String type, String action, String description, TaskId parentTask, Map<String, String> headers) {
        this(id, type, action, description, parentTask, System.currentTimeMillis(), System.nanoTime(), headers);
    }

    public Task(
        long id,
        String type,
        String action,
        String description,
        TaskId parentTask,
        long startTime,
        long startTimeNanos,
        Map<String, String> headers
    ) {
        this.context = new TaskContext(id, action, parentTask, headers);
        this.type = type;
        this.description = description;
        this.startTime = startTime;
        this.startTimeNanos = startTimeNanos;
    }

    /**
     * Build a version of the task status you can throw over the wire and back
     * to the user.
     *
     * @param localNodeId
     *            the id of the node this task is running on
     * @param detailed
     *            should the information include detailed, potentially slow to
     *            generate data?
     */
    public final TaskInfo taskInfo(String localNodeId, boolean detailed) {
        String description = null;
        Task.Status status = null;
        if (detailed) {
            description = getDescription();
            status = getStatus();
        }
        return taskInfo(localNodeId, description, status);
    }

    /**
     * Build a proper {@link TaskInfo} for this task.
     */
    protected final TaskInfo taskInfo(String localNodeId, String description, Status status) {
        TaskId taskId = new TaskId(localNodeId, getId());
        Optional<OriginalTaskInfo> originalTaskInfo = getOriginalTaskInfo();
        return new TaskInfo(
            taskId,
            getType(),
            localNodeId,
            getAction(),
            description,
            status,
            startTime,
            System.nanoTime() - startTimeNanos,
            this instanceof CancellableTask,
            this instanceof CancellableTask && ((CancellableTask) this).isCancelled(),
            context.getParentTaskId(),
            context.headers(),
            originalTaskInfo.map(OriginalTaskInfo::originalTaskId).orElse(taskId),
            originalTaskInfo.map(OriginalTaskInfo::originalStartTimeMillis).orElse(startTime)
        );
    }

    /**
     * Returns task id
     */
    public long getId() {
        return context.getId();
    }

    /**
     * Returns task channel type (netty, transport, direct)
     */
    public String getType() {
        return type;
    }

    /**
     * Returns task action
     */
    public String getAction() {
        return context.getAction();
    }

    /**
     * Generates task description
     */
    public String getDescription() {
        return description;
    }

    /**
     * Returns the task's start time as a wall clock time since epoch ({@link System#currentTimeMillis()} style).
     */
    public long getStartTime() {
        return startTime;
    }

    /**
     * Returns the task's start time in nanoseconds ({@link System#nanoTime()} style).
     */
    public long getStartTimeNanos() {
        return startTimeNanos;
    }

    /**
     * Returns id of the parent task or NO_PARENT_ID if the task doesn't have any parent tasks
     */
    public TaskId getParentTaskId() {
        return context.getParentTaskId();
    }

    /**
     * Build a status for this task or null if this task doesn't have status.
     * Since most tasks don't have status this defaults to returning null. While
     * this can never perform IO it might be a costly operation, requiring
     * collating lists of results, etc. So only use it if you need the value.
     */
    public Status getStatus() {
        return null;
    }

    @Override
    public String toString() {
        return "Task{id="
            + context.getId()
            + ", type='"
            + type
            + "', action='"
            + context.getAction()
            + "', description='"
            + description
            + "', parentTask="
            + context.getParentTaskId()
            + ", startTime="
            + startTime
            + ", headers="
            + context.headers()
            + ", startTimeNanos="
            + startTimeNanos
            + '}';
    }

    /**
     * Report of the internal status of a task. These can vary wildly from task
     * to task because each task is implemented differently but we should try
     * to keep each task consistent from version to version where possible.
     * That means each implementation of {@linkplain Task.Status#toXContent}
     * should avoid making backwards incompatible changes to the rendered
     * result. But if we change the way a request is implemented it might not
     * be possible to preserve backwards compatibility. In that case, we
     * <b>can</b> change this on version upgrade but we should be careful
     * because some statuses (reindex) have become defacto standardized because
     * they are used by systems like Kibana.
     */
    public interface Status extends ToXContentObject, NamedWriteable {}

    /**
     * Returns stored task header associated with the task
     */
    public String getHeader(String header) {
        return context.getHeader(header);
    }

    @Nullable
    public String getProjectId() {
        return getHeader(X_ELASTIC_PROJECT_ID_HTTP_HEADER);
    }

    public Map<String, String> headers() {
        return context.headers();
    }

    /**
     * What identifies this task in the thread context of the work done on behalf of it, see {@link #TASK_CONTEXT}.
     */
    public TaskContext getTaskContext() {
        return context;
    }

    /**
     * Whether result storage should use create-if-absent semantics instead of unconditional overwrite. Subclasses override this to
     * prevent overwriting a result that was already stored.
     */
    public boolean useCreateSemanticsForResultStorage() {
        return false;
    }

    public TaskResult result(DiscoveryNode node, Exception error) throws IOException {
        return new TaskResult(taskInfo(node.getId(), true), error);
    }

    public TaskResult result(DiscoveryNode node, ActionResponse response) throws IOException {
        if (response instanceof ToXContent) {
            return new TaskResult(taskInfo(node.getId(), true), (ToXContent) response);
        } else {
            throw new IllegalStateException("response has to implement ToXContent to be able to store the results");
        }
    }

    @Override
    public String getSpanId() {
        return "task-" + getId();
    }

    protected record OriginalTaskInfo(TaskId originalTaskId, long originalStartTimeMillis) {

        public OriginalTaskInfo {
            requireNonNull(originalTaskId);
        }
    }

    /// If this task is continuing the work of another task on a node that was shut down, returns basic information about the original task.
    /// Otherwise, returns [Optional#empty()].
    protected Optional<OriginalTaskInfo> getOriginalTaskInfo() {
        return Optional.empty();
    }

    public Optional<TaskId> getOriginalTaskId() {
        return getOriginalTaskInfo().map(OriginalTaskInfo::originalTaskId);
    }
}
