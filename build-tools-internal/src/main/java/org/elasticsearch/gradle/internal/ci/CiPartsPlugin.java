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
import org.gradle.api.specs.Spec;
import org.gradle.api.tasks.testing.Test;
import org.gradle.language.base.plugins.LifecycleBasePlugin;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import javax.inject.Inject;

import static org.elasticsearch.gradle.internal.util.ParamsUtils.BUILD_PARAMS_SERVICE_NAME;
import static org.elasticsearch.gradle.internal.util.ParamsUtils.loadBuildParams;

/**
 * Registers {@code checkPart1..N}, which split {@code check} across CI jobs as listed in the checked-in
 * {@link CiPartAssignment}: whole projects, and the shards of test tasks too long to run in one part. In each project, the
 * part task of the project's home part depends on its {@code check}, and every part task depends on the project's split
 * test tasks that it holds shards of. Running every part therefore runs exactly what {@code check} runs.
 *
 * <p>Everything here reads only the project's own tasks, by name, so the plugin works with isolated projects.
 *
 * <p>When part tasks are requested, the plugin decides what each of the project's test tasks runs:
 * <ul>
 *     <li>a split test task runs the shards that the requested parts hold, by excluding the test classes of other
 *     shards or, for YAML suites, through the {@code tests.rest.shard} system property read by
 *     {@code ESClientYamlSuiteTestCase}; when they hold none (the task is only in the home part's graph through
 *     {@code check}), it is skipped;</li>
 *     <li>any other test task only runs if its project's home part is requested. A project's {@code check} can depend on
 *     another project's test tasks (a plugin's {@code check} on those of its QA projects, say), which would otherwise
 *     run in more than one part.</li>
 * </ul>
 * Every other invocation (including {@code check} and reproducing a failure) runs whole test tasks as usual.
 *
 * <p>When part tasks are requested, test tasks that start clusters are also limited by {@link CiHeavyTestThrottle}.
 *
 * <p>The {@code bcUpgradeTest} suite ({@code bcUpgradeTestPartN}) works the same way, with {@code bcUpgradeTest} in place
 * of {@code check} and an assignment of its own. Splitting it by class is safe because each upgrade test class starts and
 * upgrades its own cluster. So does the ES|QL release test suite ({@code releaseTestCheckEsqlPartN}), whose assignment
 * lists the projects in it and the tasks each one's home part runs (see {@link CiPartAssignment#roots()}). One build runs
 * the part tasks of one suite.
 */
public abstract class CiPartsPlugin implements Plugin<Project> {

    public static final String ASSIGNMENT_FILE = ".ci/test-parts/assignment.json";
    public static final String CHECK_PART_TASK_PREFIX = "checkPart";
    public static final String BC_UPGRADE_ASSIGNMENT_FILE = ".ci/test-parts/bc-upgrade/assignment.json";
    public static final String BC_UPGRADE_PART_TASK_PREFIX = "bcUpgradeTestPart";
    public static final String ESQL_RELEASE_ASSIGNMENT_FILE = ".ci/test-parts/esql-release/assignment.json";
    public static final String ESQL_RELEASE_PART_TASK_PREFIX = "releaseTestCheckEsqlPart";
    static final String REST_TESTS_SHARD_PROPERTY = "tests.rest.shard";

    /**
     * A set of part tasks: {@code <taskPrefix>N} runs the share of {@code rootTask} that the assignment in
     * {@code assignmentFile} gives part N, and, if {@code assembles}, the home part also runs {@code assemble} when
     * {@link CiPartsExtension#getIncludeAssemble()} asks for it. A suite without a {@code rootTask} takes each project's
     * tasks from {@link CiPartAssignment#roots()}. Which projects are in a suite: see {@link #inSuite}.
     */
    record Suite(String taskPrefix, String rootTask, String assignmentFile, boolean assembles, boolean everyProject) {
        /** Matches a requested part task, e.g. {@code checkPart3} or {@code :server:checkPart3}; group 1 is the part. */
        Pattern partTaskPattern() {
            return Pattern.compile("(?:^|:)" + taskPrefix + "(\\d+)$");
        }
    }

    static final Suite CHECK = new Suite(CHECK_PART_TASK_PREFIX, LifecycleBasePlugin.CHECK_TASK_NAME, ASSIGNMENT_FILE, true, true);
    static final Suite BC_UPGRADE = new Suite(BC_UPGRADE_PART_TASK_PREFIX, "bcUpgradeTest", BC_UPGRADE_ASSIGNMENT_FILE, true, false);
    // the ES|QL release test jobs are release builds that only test, so they never assemble
    static final Suite ESQL_RELEASE = new Suite(ESQL_RELEASE_PART_TASK_PREFIX, null, ESQL_RELEASE_ASSIGNMENT_FILE, false, false);
    static final List<Suite> SUITES = List.of(CHECK, BC_UPGRADE, ESQL_RELEASE);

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
        List<String> taskNames = project.getGradle().getStartParameter().getTaskNames();
        Suite requestedSuite = null;
        for (Suite suite : SUITES) {
            CiPartAssignment assignment = assignmentService(project, suite).get().assignment();
            registerPartTasks(project, suite, assignment, extension);
            Set<Integer> requested = requestedParts(suite, taskNames);
            if (requested.isEmpty() == false) {
                if (requestedSuite != null) {
                    throw new IllegalArgumentException(
                        "CI part tasks of [" + requestedSuite.taskPrefix() + "] and [" + suite.taskPrefix() + "] cannot run in one build"
                    );
                }
                requestedSuite = suite;
                configureRequestedParts(project, suite, assignment, requested);
            }
        }
        if (requestedSuite != null) {
            throttleHeavyTests(project);
        }
    }

    private static void registerPartTasks(Project project, Suite suite, CiPartAssignment assignment, CiPartsExtension extension) {
        int home = assignment.homePart(project.getPath());
        List<String> roots = assignment.rootTasks(project.getPath(), suite.rootTask());
        List<String> splitTasks = splitTaskNames(project, assignment);
        for (int part = 1; part <= assignment.parts(); part++) {
            int thisPart = part;
            project.getTasks().register(suite.taskPrefix() + part, t -> {
                t.setGroup(LifecycleBasePlugin.VERIFICATION_GROUP);
                t.setDescription("Runs the share of " + roots + " that CI part " + thisPart + " of " + assignment.parts() + " holds.");
                if (thisPart == home) {
                    // most projects have no bcUpgradeTest; their part tasks are empty (but for assemble below)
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
                        if (found.isEmpty() == false && inSuite(suite, assignment, project.getPath()) == false) {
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
                if (splitTasks.isEmpty() == false) {
                    t.dependsOn((Callable<List<String>>) () -> splitTasksInPart(project, assignment, splitTasks, thisPart));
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
     * Whether {@code projectPath} is in {@code suite}: the projects its assignment lists in {@link CiPartAssignment#roots()}
     * if it lists any, else every project for a suite of every project, else the projects its assignment places. Only a project in the suite has its test tasks limited to its home part: a project outside it can
     * still have test tasks that a project in the suite depends on, which then run wherever they are needed. Placing such
     * a project by the hash of its path would skip them in every part but one, possibly one that does not need them.
     */
    static boolean inSuite(Suite suite, CiPartAssignment assignment, String projectPath) {
        if (assignment.roots().isEmpty() == false) {
            return assignment.roots().containsKey(projectPath);
        }
        return suite.everyProject() || assignment.places(projectPath);
    }

    /**
     * Logs that {@code project} runs in {@code part} only because of the hash of its path: a project the assignment does
     * not place (one added since it was generated, say) is not balanced against the others until it is regenerated.
     */
    private static void warnUnplaced(Project project, Suite suite, int part) {
        project.getLogger()
            .warn(
                "Project [{}] is not in [{}]; CI part [{}] runs it, chosen by a hash of its path. Regenerate the assignment "
                    + "to place it by its duration, see .ci/test-parts/README.md.",
                project.getPath(),
                suite.assignmentFile(),
                part
            );
    }

    private static void configureRequestedParts(Project project, Suite suite, CiPartAssignment assignment, Set<Integer> requested) {
        if (inSuite(suite, assignment, project.getPath()) == false) {
            return;
        }
        int home = assignment.homePart(project.getPath());
        boolean homeRequested = requested.contains(home);
        if (homeRequested && assignment.places(project.getPath()) == false) {
            warnUnplaced(project, suite, home);
        }
        project.getTasks().withType(Test.class).configureEach(test -> configureTest(test, assignment, requested, homeRequested));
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

    /** The names of this project's test tasks that the assignment splits. */
    static List<String> splitTaskNames(Project project, CiPartAssignment assignment) {
        String prefix = project.getPath().equals(":") ? ":" : project.getPath() + ":";
        List<String> names = new ArrayList<>();
        for (String taskPath : assignment.splits().keySet()) {
            if (taskPath.startsWith(prefix) && taskPath.indexOf(':', prefix.length()) < 0) {
                names.add(taskPath.substring(prefix.length()));
            }
        }
        return names;
    }

    /**
     * The split test tasks of {@code project} with a shard in {@code part}. Only ones that exist: a task removed or renamed
     * since the assignment was generated is left out rather than failing the build.
     */
    private static List<String> splitTasksInPart(Project project, CiPartAssignment assignment, List<String> splitTasks, int part) {
        Set<String> existing = project.getTasks().getNames();
        String prefix = project.getPath().equals(":") ? ":" : project.getPath() + ":";
        return splitTasks.stream()
            .filter(existing::contains)
            .filter(name -> assignment.shardsInParts(prefix + name, Set.of(part)).isEmpty() == false)
            .toList();
    }

    static void configureTest(Test test, CiPartAssignment assignment, Set<Integer> requested, boolean homeRequested) {
        CiPartAssignment.Split split = assignment.split(test.getPath());
        if (split == null) {
            if (homeRequested == false) {
                test.onlyIf("its project runs in another CI part", new Never());
            }
            return;
        }
        Set<Integer> shards = assignment.shardsInParts(test.getPath(), requested);
        if (shards.isEmpty()) {
            test.onlyIf("its shards run in other CI parts", new Never());
            return;
        }
        if (shards.size() == split.count()) {
            return;
        }
        String shardSpec = split.count() + ":" + shards.stream().map(String::valueOf).collect(Collectors.joining(","));
        // through Task, since Test#getInputs() is declared with an internal Gradle return type
        Task task = test;
        task.getInputs().property("ciShards", split.by() + "=" + shardSpec);
        switch (split.by()) {
            case CLASS -> test.exclude(new ClassShardSpec(split.count(), Set.copyOf(shards)));
            case YAML_FILE -> test.systemProperty(REST_TESTS_SHARD_PROPERTY, shardSpec);
        }
    }

    private Provider<CiPartsBuildService> assignmentService(Project project, Suite suite) {
        return project.getGradle()
            .getSharedServices()
            .registerIfAbsent("ciParts-" + suite.taskPrefix(), CiPartsBuildService.class, spec -> {
                spec.getParameters().getAssignmentFile().set(suite.assignmentFile());
                spec.getParameters()
                    .getAssignmentJson()
                    .set(getProviders().fileContents(project.getLayout().getSettingsDirectory().file(suite.assignmentFile())).getAsText());
            });
    }

    /** The parts named by part task requests of {@code suite}, e.g. {@code checkPart3} or {@code :server:checkPart3}. */
    static Set<Integer> requestedParts(Suite suite, List<String> taskNames) {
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

    /** A class rather than a lambda, so that the configuration cache can store it. */
    private static final class Never implements Spec<Task> {
        @Override
        public boolean isSatisfiedBy(Task task) {
            return false;
        }
    }
}
