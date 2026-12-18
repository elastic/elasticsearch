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

import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.TaskManager;

import java.util.Collection;
import java.util.List;

/**
 * Records the work threads do on behalf of Elasticsearch tasks as
 * <a href="https://github.com/async-profiler/async-profiler/blob/master/docs/IntegratingAsyncProfiler.md#span-api">async-profiler
 * spans</a>, so that profiles can be filtered and correlated by task, action and owning REST endpoint.
 * <p>
 * This has no effect (beyond a volatile read per task switch on a thread) unless async-profiler is attached to the JVM, for example
 * with {@code asprof start -e cpu --wall 10ms -f es.jfr <pid>}, and records to a JFR file. The spans then appear as
 * {@code profiler.Span} events in that file, see {@link TaskSpanRecorder} for their tags.
 */
public class TaskProfilerSpansPlugin extends Plugin {

    /**
     * For now, enable the feature only on snapshot builds.
     * While we don't expect a measurable overhead if no profiler is attached, this is just to be safe.
     */
    public static final FeatureFlag TASK_PROFILER_SPANS_FEATURE_FLAG = new FeatureFlag("task_profiler_spans");

    public TaskProfilerSpansPlugin() {
        if (TASK_PROFILER_SPANS_FEATURE_FLAG.isEnabled()) {
            // async-profiler binds to the Recording class when it attaches, but only if the class is already initialized
            Recording.state();
        }
    }

    @Override
    public Collection<?> createComponents(PluginServices services) {
        if (TASK_PROFILER_SPANS_FEATURE_FLAG.isEnabled() == false) {
            return List.of();
        }
        TaskManager taskManager = services.taskManager();
        TaskSpanRecorder recorder = new TaskSpanRecorder(taskManager.getNodeId(), taskManager::getTask);
        services.threadPool().getThreadContext().setTaskContextListener(recorder);
        taskManager.registerAddedTaskListener(recorder);
        taskManager.registerRemovedTaskListener(recorder);
        return List.of();
    }
}
