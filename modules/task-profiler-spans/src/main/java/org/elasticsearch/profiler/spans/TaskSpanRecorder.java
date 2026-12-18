/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.profiler.spans;

import one.profiler.Span;

import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.AddedTaskListener;
import org.elasticsearch.tasks.RemovedTaskListener;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskContext;
import org.elasticsearch.tasks.TaskId;

import java.util.function.LongFunction;

/**
 * Emits an async-profiler span for every stretch of time a thread works on behalf of a task.
 * <p>
 * async-profiler spans are bound to a single thread, while a task typically hops between threads. A task therefore shows up as
 * several spans with the same tag, one per stretch of work on a thread, and only stretches that contain at least one profiling
 * sample are recorded. The tag is a {@code ;}-separated list of {@code key=value} pairs, to be filtered by regex (e.g.
 * {@code jfrconv --tag '.*action=indices:data/read/esql.*'}) and to be parsed by tools reconstructing the task tree. In values,
 * {@code %}, {@code ;} and {@code =} are percent-encoded ({@code %25}, {@code %3B}, {@code %3D}). Parsers must ignore unknown keys,
 * so that keys can be added later:
 * <ul>
 *     <li>{@code rest}: method and route pattern of the REST request owning the task, e.g. {@code POST /_query}. Only for tasks
 *     registered on the node that received the request, tasks on other nodes are tied to it by their parent.</li>
 *     <li>{@code req}: id of the REST request owning the task, along with {@code rest}. Shared by all its tasks on the node that
 *     received the request, including those without parent</li>
 *     <li>{@code action}: the task's action, e.g. {@code indices:data/read/esql}</li>
 *     <li>{@code task}: the task id, {@code nodeId:id}</li>
 *     <li>{@code parent}: the parent task id, if any, possibly of a task on another node</li>
 *     <li>{@code trace}: the trace id of the request, if any</li>
 * </ul>
 * A zero-length span marks the registration of the task. Spans of work are never zero-length, as they contain at least one profiling
 * sample.
 * Not every task becomes the task of a thread context: a task registered while another task is in context leaves the work
 * attributed to the outer task. The registration span makes sure that such tasks still show up in the recording with their action
 * and parent if they have subtasks, so that the task tree can be reconstructed. Since that is only known once the task completes,
 * the registration span is emitted when the task is unregistered, back-dated to its registration, or to its unregistration if it
 * was registered before the recording started. It is left out for tasks without subtasks registered on this node, which are most
 * tasks and would mostly contribute their tag to the size of the recording, as most of them never get a span of work recorded.
 * Whether they do is unknown here, async-profiler does not tell whether a span contained a sample. Tasks without subtasks thus only
 * show up through their spans of work, starting with the first of them rather than with their registration.
 * Subtasks on other nodes go unnoticed, so their parent may be missing from the recording of its node.
 */
class TaskSpanRecorder implements ThreadContext.TaskContextListener, AddedTaskListener, RemovedTaskListener {

    /**
     * The open span of a thread.
     */
    private static final class ThreadState {
        TaskContext task;
        long start;
    }

    /**
     * What is recorded about a task while profiling, kept in {@link TaskContext#getProfilerState()}.
     */
    static final class TaskState {
        /**
         * Built only once per task, rather than for every span, most of which are dropped for not containing a sample.
         * Not volatile: racing threads compute the same immutable string.
         */
        String tag;
        /**
         * Profiler timestamp of the registration of the task, {@code 0} if registered before the recording started.
         */
        long registeredAt;
        volatile boolean hasSubtasks;
    }

    private final ThreadLocal<ThreadState> threadStates = ThreadLocal.withInitial(ThreadState::new);
    private final String localNodeId;
    private final LongFunction<Task> localTasks;

    /**
     * @param localTasks looks up a task registered on this node by id, {@code null} if there is none
     */
    TaskSpanRecorder(String localNodeId, LongFunction<Task> localTasks) {
        this.localNodeId = localNodeId;
        this.localTasks = localTasks;
    }

    @Override
    public void onTaskContextChanged(@Nullable TaskContext task) {
        final ThreadState state = threadStates.get();
        if (state.task != null && state.start != 0) {
            Span.endIfProfiled(state.start, cachedTag(state.task));
        }
        state.task = task;
        // 0 if async-profiler is not recording
        state.start = task == null ? 0 : Span.start();
    }

    @Override
    public void onAdded(Task task) {
        final long now = Span.start();
        if (now != 0) {
            onAdded(task.getTaskContext(), now);
        }
    }

    void onAdded(TaskContext task, long now) {
        taskState(task).registeredAt = now;
        final TaskId parent = task.getParentTaskId();
        if (parent.isSet() && parent.getNodeId().equals(localNodeId)) {
            final Task parentTask = localTasks.apply(parent.getId());
            if (parentTask != null) {
                final TaskState parentState = taskState(parentTask.getTaskContext());
                // if check to avoid frequent volatile writes (memory fence)
                if (parentState.hasSubtasks == false) {
                    parentState.hasSubtasks = true;
                }
            }
        }
    }

    @Override
    public void onRemoved(Task task) {
        final TaskContext context = task.getTaskContext();
        if (context.getProfilerState() instanceof TaskState taskState && taskState.hasSubtasks) {
            // Emit a zero-length registration span for this task if it has sub-tasks
            // This ensures that the tree of tasks in the JFR isn't missing any nodes for reconstruction
            // We don't emit registrations spans for every task as that bloats the size of the JFR too much
            final long now = Span.start();
            if (now != 0) {
                final long registeredAt = taskState.registeredAt != 0 ? taskState.registeredAt : now;
                Span.emit(registeredAt, registeredAt, cachedTag(context));
            }
        }
    }

    /**
     * Racing threads may each create the state of a task registered before the recording started, losing what the others record.
     * At worst, that drops the registration span of the task.
     */
    static TaskState taskState(TaskContext task) {
        if (task.getProfilerState() instanceof TaskState taskState) {
            return taskState;
        }
        final TaskState taskState = new TaskState();
        task.setProfilerState(taskState);
        return taskState;
    }

    String cachedTag(TaskContext task) {
        final TaskState taskState = taskState(task);
        String tag = taskState.tag;
        if (tag == null) {
            tag = tag(task);
            taskState.tag = tag;
        }
        return tag;
    }

    String tag(TaskContext task) {
        final StringBuilder tag = new StringBuilder(128);
        final TaskContext.RestOrigin restOrigin = task.getRestOrigin();
        if (restOrigin != null) {
            appendValue(tag.append("rest="), restOrigin.route()).append(';');
            appendValue(tag.append("req="), restOrigin.requestId()).append(';');
        }
        appendValue(tag.append("action="), task.getAction());
        appendValue(tag.append(";task="), localNodeId + ':' + task.getId());
        final TaskId parent = task.getParentTaskId();
        if (parent.isSet()) {
            appendValue(tag.append(";parent="), parent.toString());
        }
        final String traceId = task.getHeader(Task.TRACE_ID);
        if (traceId != null) {
            appendValue(tag.append(";trace="), traceId);
        }
        return tag.toString();
    }

    private static StringBuilder appendValue(StringBuilder tag, String value) {
        for (int i = 0; i < value.length(); i++) {
            final char c = value.charAt(i);
            switch (c) {
                case '%' -> tag.append("%25");
                case ';' -> tag.append("%3B");
                case '=' -> tag.append("%3D");
                default -> tag.append(c);
            }
        }
        return tag;
    }
}
