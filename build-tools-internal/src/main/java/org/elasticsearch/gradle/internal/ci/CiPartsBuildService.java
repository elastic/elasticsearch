/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.gradle.api.Task;
import org.gradle.api.logging.Logger;
import org.gradle.api.logging.Logging;
import org.gradle.api.provider.Property;
import org.gradle.api.services.BuildService;
import org.gradle.api.services.BuildServiceParameters;
import org.gradle.api.tasks.TaskContainer;
import org.gradle.api.tasks.TaskProvider;

import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Parses the checked-in CI part assignment once per build instead of once per project, lets a part's tasks in one
 * project find the part's long-running test tasks in other projects while the task graph is built, and logs the test
 * tasks the assignment does not list.
 */
public abstract class CiPartsBuildService implements BuildService<CiPartsBuildService.Params> {

    private static final Logger LOGGER = Logging.getLogger(CiPartsBuildService.class);

    public interface Params extends BuildServiceParameters {
        /** Path of the assignment file relative to the root of the build, for error messages. */
        Property<String> getAssignmentFile();

        /** Contents of the assignment file; absent when the file does not exist. */
        Property<String> getAssignmentJson();
    }

    private CiPartAssignment assignment;
    private final Map<String, TaskContainer> tasksByProject = new ConcurrentHashMap<>();
    private final Map<String, Integer> unassignedTestTasks = new TreeMap<>();

    public synchronized CiPartAssignment assignment() {
        if (assignment == null) {
            if (getParameters().getAssignmentJson().isPresent() == false) {
                throw new IllegalStateException("CI part assignment " + getParameters().getAssignmentFile().get() + " is missing");
            }
            assignment = CiPartAssignment.parse(getParameters().getAssignmentJson().get());
        }
        return assignment;
    }

    /** Makes the tasks of {@code projectPath} findable by {@link #findTask}. */
    public void registerTasks(String projectPath, TaskContainer tasks) {
        tasksByProject.put(projectPath, tasks);
    }

    /**
     * The task at {@code taskPath}, if its project registered its tasks and has a task of that name. Only call this
     * once every project is configured, i.e. while the task graph is built.
     */
    public Optional<TaskProvider<Task>> findTask(String taskPath) {
        int colon = taskPath.lastIndexOf(':');
        TaskContainer tasks = tasksByProject.get(colon <= 0 ? ":" : taskPath.substring(0, colon));
        String name = taskPath.substring(colon + 1);
        if (tasks == null || tasks.getNames().contains(name) == false) {
            return Optional.empty();
        }
        return Optional.of(tasks.named(name));
    }

    /**
     * Records that test task {@code taskPath}, which the assignment does not list, runs in {@code part}, and logs it the
     * first time. Such a task (one added since the assignment was generated, say) goes to a part chosen by a hash of its
     * path, so it is not balanced against the other tasks until the assignment is regenerated.
     */
    public synchronized void reportUnassignedTestTask(String taskPath, int part) {
        if (unassignedTestTasks.putIfAbsent(taskPath, part) == null) {
            LOGGER.warn(
                "Test task [{}] is not in [{}]; CI part [{}] runs it, chosen by a hash of its path. Regenerate the assignment "
                    + "to place it by its duration, see .ci/test-parts/README.md.",
                taskPath,
                getParameters().getAssignmentFile().get(),
                part
            );
        }
    }

    /** The test tasks reported by {@link #reportUnassignedTestTask}, with the part each runs in. */
    public synchronized Map<String, Integer> unassignedTestTasks() {
        return new TreeMap<>(unassignedTestTasks);
    }
}
