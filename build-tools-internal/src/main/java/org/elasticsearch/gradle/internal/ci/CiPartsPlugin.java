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
import org.gradle.api.provider.Provider;
import org.gradle.api.provider.ProviderFactory;
import org.gradle.api.tasks.testing.Test;
import org.gradle.language.base.plugins.LifecycleBasePlugin;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.inject.Inject;

import static org.elasticsearch.gradle.internal.util.ParamsUtils.BUILD_PARAMS_SERVICE_NAME;
import static org.elasticsearch.gradle.internal.util.ParamsUtils.loadBuildParams;

/**
 * Registers {@code checkPart1..N}, which split {@code check} across CI jobs one whole project at a time, as listed in the
 * checked-in {@link CiPartAssignment}: in each project, the part task of the project's home part depends on its
 * {@code check}, and the others on nothing. Running every part therefore runs exactly what {@code check} runs.
 *
 * <p>Everything here reads only the project's own tasks, by name, so the plugin works with isolated projects.
 *
 * <p>When part tasks are requested, test tasks that start clusters are also limited by {@link CiHeavyTestThrottle}.
 */
public abstract class CiPartsPlugin implements Plugin<Project> {

    public static final String ASSIGNMENT_FILE = ".ci/test-parts/assignment.json";
    public static final String CHECK_PART_TASK_PREFIX = "checkPart";
    /** Matches a requested part task, e.g. {@code checkPart3} or {@code :server:checkPart3}; group 1 is the part. */
    private static final Pattern PART_TASK = Pattern.compile("(?:^|:)" + CHECK_PART_TASK_PREFIX + "(\\d+)$");

    @Inject
    protected abstract ProviderFactory getProviders();

    /**
     * Release builds verify {@code assemble} alongside {@code check}, so a release build's home part runs both.
     * Builds without {@code elasticsearch.global-build-info}, like plugin tests, are treated as snapshot builds.
     */
    private static boolean isReleaseBuild(Project project) {
        if (project.getGradle().getSharedServices().getRegistrations().findByName(BUILD_PARAMS_SERVICE_NAME) == null) {
            return false;
        }
        return loadBuildParams(project).get().getSnapshotBuild() == false;
    }

    @Override
    public void apply(Project project) {
        project.getPluginManager().apply(LifecycleBasePlugin.class);
        CiPartsExtension extension = project.getExtensions().create("ciParts", CiPartsExtension.class);
        extension.getIncludeAssemble().convention(getProviders().provider(() -> isReleaseBuild(project)));
        CiPartAssignment assignment = assignmentService(project).get().assignment();
        int home = assignment.homePart(project.getPath());

        for (int part = 1; part <= assignment.parts(); part++) {
            int thisPart = part;
            project.getTasks().register(CHECK_PART_TASK_PREFIX + part, t -> {
                t.setGroup(LifecycleBasePlugin.VERIFICATION_GROUP);
                t.setDescription("Runs 'check' if CI part " + thisPart + " of " + assignment.parts() + " holds this project.");
                if (thisPart == home) {
                    t.dependsOn(LifecycleBasePlugin.CHECK_TASK_NAME);
                    t.dependsOn(
                        (Callable<List<String>>) () -> extension.getIncludeAssemble().get()
                            ? List.of(LifecycleBasePlugin.ASSEMBLE_TASK_NAME)
                            : List.of()
                    );
                }
            });
        }

        Set<Integer> requested = requestedParts(project.getGradle().getStartParameter().getTaskNames());
        if (requested.isEmpty()) {
            return;
        }
        if (requested.contains(home) && assignment.places(project.getPath()) == false) {
            project.getLogger()
                .warn(
                    "Project [{}] is not in [{}]; CI part [{}] runs it, chosen by a hash of its path. Regenerate the assignment "
                        + "to place it by its duration, see .ci/test-parts/README.md.",
                    project.getPath(),
                    ASSIGNMENT_FILE,
                    home
                );
        }
        throttleHeavyTests(project);
    }

    /**
     * Part tasks are what CI runs, so only then are test tasks that start clusters limited to
     * {@link CiHeavyTestThrottle}'s share of the workers; other builds (a developer's, say) are not throttled.
     */
    private void throttleHeavyTests(Project project) {
        int maxWorkers = project.getGradle().getStartParameter().getMaxWorkerCount();
        Provider<String> override = getProviders().systemProperty(CiHeavyTestThrottle.MAX_PARALLEL_PROPERTY);
        int limit = override.isPresent() ? Integer.parseInt(override.get()) : CiHeavyTestThrottle.defaultLimit(maxWorkers);
        if (limit < 0) {
            throw new IllegalArgumentException(CiHeavyTestThrottle.MAX_PARALLEL_PROPERTY + " must not be negative but was " + limit);
        }
        if (limit == 0) {
            return;
        }
        Provider<CiHeavyTestThrottle> throttle = project.getGradle()
            .getSharedServices()
            .registerIfAbsent("ciHeavyTestThrottle", CiHeavyTestThrottle.class, spec -> spec.getMaxParallelUsages().set(limit));
        project.getTasks().withType(Test.class).configureEach(test -> {
            if (CiHeavyTestThrottle.isHeavy(test.getName())) {
                test.usesService(throttle);
            }
        });
    }

    private Provider<CiPartsBuildService> assignmentService(Project project) {
        return project.getGradle().getSharedServices().registerIfAbsent("ciParts", CiPartsBuildService.class, spec -> {
            spec.getParameters().getAssignmentFile().set(ASSIGNMENT_FILE);
            spec.getParameters()
                .getAssignmentJson()
                .set(getProviders().fileContents(project.getLayout().getSettingsDirectory().file(ASSIGNMENT_FILE)).getAsText());
        });
    }

    /** The parts named by part task requests, e.g. {@code checkPart3} or {@code :server:checkPart3}. */
    static Set<Integer> requestedParts(List<String> taskNames) {
        Set<Integer> parts = new TreeSet<>();
        for (String name : taskNames) {
            Matcher matcher = PART_TASK.matcher(name);
            if (matcher.find()) {
                parts.add(Integer.parseInt(matcher.group(1)));
            }
        }
        return parts;
    }
}
