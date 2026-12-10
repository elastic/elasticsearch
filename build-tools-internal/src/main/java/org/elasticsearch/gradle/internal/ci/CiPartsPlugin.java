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
 * Registers the part tasks of the suites declared in {@code settings.gradle} (see {@link CiPartsSettingsPlugin}). For the
 * {@code check} suite, {@code checkPart1..N} split {@code check} across CI jobs one whole project at a time, as listed in the
 * checked-in {@link CiPartAssignment}: in each project, the part task of the project's home part depends on its
 * {@code check}, and the others on nothing. Running every part therefore runs exactly what {@code check} runs. Other
 * suites, like {@code bcUpgradeTestPartN}, work the same way with their own root task and assignment. A suite without a
 * root task, like the ES|QL release tests' {@code releaseTestCheckEsqlPartN}, has its assignment list the projects in it
 * and the tasks each one's home part runs (see {@link CiPartAssignment#roots()}). One build runs the part tasks of one
 * suite.
 *
 * <p>The suites come from {@link CiPartSuitesService}; in a build without it the plugin registers no part tasks. Everything
 * else here reads only the project's own tasks, by name, so the plugin works with isolated projects.
 *
 * <p>When part tasks are requested, test tasks that start clusters are also limited by {@link CiHeavyTestThrottle}.
 */
public abstract class CiPartsPlugin implements Plugin<Project> {

    @Inject
    protected abstract ProviderFactory getProviders();

    /**
     * Release builds verify {@code assemble} alongside {@code check}, so in a release build the home part of a suite that
     * {@link CiPartSuite#assembles()} runs both.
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
        List<String> taskNames = project.getGradle().getStartParameter().getTaskNames();
        CiPartSuite requestedSuite = null;
        for (CiPartSuite suite : CiPartSuitesService.suitesOf(project.getGradle())) {
            CiPartAssignment assignment = assignmentService(project, suite).get().assignment();
            registerPartTasks(project, suite, assignment, extension);
            Set<Integer> requested = requestedParts(suite, taskNames);
            if (requested.isEmpty() == false) {
                if (requestedSuite != null) {
                    throw new IllegalArgumentException(
                        "CI part tasks of ["
                            + requestedSuite.partTaskPrefix()
                            + "] and ["
                            + suite.partTaskPrefix()
                            + "] cannot run in one build"
                    );
                }
                requestedSuite = suite;
            }
        }
        if (requestedSuite != null) {
            throttleHeavyTests(project);
        }
    }

    private static void registerPartTasks(Project project, CiPartSuite suite, CiPartAssignment assignment, CiPartsExtension extension) {
        int home = assignment.homePart(project.getPath());
        List<String> roots = assignment.rootTasks(project.getPath(), suite.rootTask());
        for (int part = 1; part <= assignment.parts(); part++) {
            int thisPart = part;
            project.getTasks().register(suite.partTaskPrefix() + part, t -> {
                t.setGroup(LifecycleBasePlugin.VERIFICATION_GROUP);
                t.setDescription("Runs " + roots + " if CI part " + thisPart + " of " + assignment.parts() + " holds this project.");
                if (thisPart == home) {
                    // Most projects have no bcUpgradeTest; their part tasks are empty. A project that has the root task but
                    // that the assignment does not place still runs it here, in the part its path hashes to; this is the
                    // one place that warns about that, for every suite.
                    t.dependsOn((Callable<List<String>>) () -> {
                        List<String> found = existing(project, roots);
                        if (suite.rootTask() == null && found.size() < roots.size()) {
                            // the assignment names these tasks, so one that does not exist is stale configuration
                            project.getLogger()
                                .warn(
                                    "Project [{}] has no task {} that [{}] lists for it; see .ci/test-parts/README.md.",
                                    project.getPath(),
                                    roots.stream().filter(name -> found.contains(name) == false).toList(),
                                    suite.assignmentFile()
                                );
                        }
                        if (found.isEmpty() == false && assignment.places(project.getPath()) == false) {
                            warnUnplaced(project, suite, thisPart);
                        }
                        return found;
                    });
                    if (suite.assembles()) {
                        t.dependsOn(
                            (Callable<List<String>>) () -> extension.getIncludeAssemble().get()
                                ? List.of(LifecycleBasePlugin.ASSEMBLE_TASK_NAME)
                                : List.of()
                        );
                    }
                }
            });
        }
    }

    /** The tasks of {@code names} that {@code project} has. */
    private static List<String> existing(Project project, List<String> names) {
        Set<String> existing = project.getTasks().getNames();
        return names.stream().filter(existing::contains).toList();
    }

    /**
     * Logs that {@code project} runs in {@code part} only because of the hash of its path: a project the assignment does
     * not place (one added since it was generated, say) is not balanced against the others until it is regenerated. Logged
     * when the part task's dependencies are resolved, so only by builds that run the part.
     */
    private static void warnUnplaced(Project project, CiPartSuite suite, int part) {
        project.getLogger()
            .warn(
                "Project [{}] is not in [{}]; CI part [{}] runs it, chosen by a hash of its path. Regenerate the assignment "
                    + "to place it by its duration, see .ci/test-parts/README.md.",
                project.getPath(),
                suite.assignmentFile(),
                part
            );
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

    private Provider<CiPartsBuildService> assignmentService(Project project, CiPartSuite suite) {
        return project.getGradle().getSharedServices().registerIfAbsent("ciParts-" + suite.name(), CiPartsBuildService.class, spec -> {
            spec.getParameters().getAssignmentFile().set(suite.assignmentFile());
            spec.getParameters()
                .getAssignmentJson()
                .set(getProviders().fileContents(project.getLayout().getSettingsDirectory().file(suite.assignmentFile())).getAsText());
        });
    }

    /** The parts named by part task requests of {@code suite}, e.g. {@code checkPart3} or {@code :server:checkPart3}. */
    static Set<Integer> requestedParts(CiPartSuite suite, List<String> taskNames) {
        Pattern pattern = suite.partTaskPattern();
        Set<Integer> parts = new TreeSet<>();
        for (String name : taskNames) {
            Matcher matcher = pattern.matcher(name);
            if (matcher.find()) {
                parts.add(Integer.parseInt(matcher.group(1)));
            }
        }
        return parts;
    }
}
