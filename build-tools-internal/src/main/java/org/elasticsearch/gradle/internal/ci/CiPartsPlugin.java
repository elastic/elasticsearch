/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.Task;
import org.gradle.api.provider.Provider;
import org.gradle.api.provider.ProviderFactory;
import org.gradle.api.tasks.testing.Test;
import org.gradle.language.base.plugins.LifecycleBasePlugin;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;

import javax.inject.Inject;

/**
 * Registers {@code checkPart1..N}, which split a project's {@code check} across CI jobs as listed in the
 * checked-in {@link CiPartAssignment}.
 *
 * <p>{@code checkPartN} depends on the subset of {@code check}'s dependencies that belongs to part N: the test
 * tasks assigned to N, and, when N is the project's home part, everything else {@code check} runs (precommit
 * and other non-test verification). The project's lifecycle tasks are flattened so that test tasks behind them
 * (for example an aggregate of several test tasks) are still placed individually; tasks of other projects or
 * builds go to the home part as a whole. Because the selection is derived from {@code check} itself, running
 * every part runs exactly what {@code check} runs. Test tasks the assignment does not list are logged once.
 */
public abstract class CiPartsPlugin implements Plugin<Project> {

    public static final String ASSIGNMENT_FILE = ".ci/test-parts/assignment.json";
    public static final String CHECK_PART_TASK_PREFIX = "checkPart";

    @Inject
    protected abstract ProviderFactory getProviders();

    @Override
    public void apply(Project project) {
        project.getPluginManager().apply(LifecycleBasePlugin.class);
        Provider<CiPartsBuildService> service = project.getGradle()
            .getSharedServices()
            .registerIfAbsent(
                "ciParts",
                CiPartsBuildService.class,
                spec -> spec.getParameters()
                    .getAssignmentJson()
                    .set(getProviders().fileContents(project.getLayout().getSettingsDirectory().file(ASSIGNMENT_FILE)).getAsText())
            );
        CiPartsExtension extension = project.getExtensions().create("ciParts", CiPartsExtension.class);
        extension.getIncludeAssemble().convention(false);

        CiPartAssignment assignment = service.get().assignment();
        for (int part = 1; part <= assignment.parts(); part++) {
            int thisPart = part;
            project.getTasks().register(CHECK_PART_TASK_PREFIX + part, t -> {
                t.setGroup(LifecycleBasePlugin.VERIFICATION_GROUP);
                t.setDescription("Runs the share of 'check' assigned to CI part " + thisPart + " of " + assignment.parts() + ".");
                t.dependsOn((Callable<List<Task>>) () -> tasksForPart(project, service.get(), extension, thisPart));
            });
        }
    }

    static List<Task> tasksForPart(Project project, CiPartsBuildService service, CiPartsExtension extension, int part) {
        CiPartAssignment assignment = service.assignment();
        boolean home = assignment.homePart(project.getPath()) == part;
        Task check = project.getTasks().getByName(LifecycleBasePlugin.CHECK_TASK_NAME);
        List<Task> selected = new ArrayList<>();
        Set<Task> visited = new HashSet<>();
        for (Task dependency : check.getTaskDependencies().getDependencies(check)) {
            select(project, dependency, service, part, home, visited, selected);
        }
        if (home && extension.getIncludeAssemble().get()) {
            selected.add(project.getTasks().getByName(LifecycleBasePlugin.ASSEMBLE_TASK_NAME));
        }
        return selected;
    }

    /**
     * Adds {@code task} to {@code selected} if it belongs to {@code part}. A task of another project or build (the root
     * project's {@code check} reaches tasks of included builds) goes to the home part as a whole, without looking into it:
     * reading another project's task model breaks isolated projects, and Gradle still runs what that task depends on.
     */
    private static void select(
        Project project,
        Task task,
        CiPartsBuildService service,
        int part,
        boolean home,
        Set<Task> visited,
        List<Task> selected
    ) {
        if (visited.add(task) == false) {
            return;
        }
        CiPartAssignment assignment = service.assignment();
        if (task.getProject() != project) {
            if (home) {
                selected.add(task);
            }
        } else if (task instanceof Test) {
            if (assignment.runsInPart(task.getPath(), part)) {
                selected.add(task);
                if (assignment.places(task.getPath()) == false) {
                    service.reportUnassignedTestTask(task.getPath(), part);
                }
            }
        } else if (task.getActions().isEmpty()) {
            for (Task dependency : task.getTaskDependencies().getDependencies(task)) {
                select(project, dependency, service, part, home, visited, selected);
            }
        } else if (home) {
            selected.add(task);
        }
    }
}
