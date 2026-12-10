/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.elasticsearch.gradle.Version;
import org.elasticsearch.gradle.internal.BwcVersions;
import org.elasticsearch.gradle.internal.ElasticsearchTestBasePlugin;
import org.elasticsearch.gradle.internal.test.rest.RestTestBasePlugin;
import org.gradle.api.Action;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.Task;
import org.gradle.api.provider.Provider;
import org.gradle.api.provider.ProviderFactory;
import org.gradle.api.tasks.TaskProvider;
import org.gradle.api.tasks.testing.Test;
import org.gradle.language.base.plugins.LifecycleBasePlugin;

import java.util.ArrayList;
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
 * <p>A {@link CiPartSuite#versioned()} suite, like BWC's {@code v<version>#bwcTestPartN}, splits {@code v<version>#bwcTest}
 * for whichever BWC version is requested. Its part tasks are created by a task rule, since the versions differ between
 * branches, and one assignment serves every version: its keys name the version {@value #VERSION_PLACEHOLDER}, for example
 * {@code :qa:rolling-upgrade:v{V}#bwcTest}.
 *
 * <p>The suites come from {@link CiPartSuitesService}; in a build without it the plugin registers no part tasks. Everything
 * else here reads only the project's own tasks, by name, so the plugin works with isolated projects.
 *
 * <p>When part tasks are requested, test tasks that start clusters are also limited by {@link CiHeavyTestThrottle}.
 */
public abstract class CiPartsPlugin implements Plugin<Project> {

    /** Stands for the BWC version in a versioned suite's assignment keys. */
    public static final String VERSION_PLACEHOLDER = "{V}";
    /** The BWC version a task name starts with, as in {@code v9.1.0#bwcTest}. */
    private static final Pattern VERSIONED_TASK_NAME = Pattern.compile("^v(" + CiPartSuite.VERSION_REGEX + ")#");

    /**
     * Names the tasks of one BWC version and turns their paths into assignment keys. For a suite without versions
     * ({@code version} empty) names stay as they are and keys are the task paths.
     */
    record Keys(String version) {
        static final Keys NONE = new Keys("");

        String key(String taskPath) {
            return version.isEmpty() ? taskPath : taskPath.replace(":v" + version + "#", ":v" + VERSION_PLACEHOLDER + "#");
        }

        /** The task name of this version for a root task name, e.g. {@code v9.1.0#bwcTest} for {@code bwcTest}. */
        String taskName(String name) {
            return version.isEmpty() ? name : "v" + version + "#" + name;
        }
    }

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
            throttleHeavyTests(project, requestedSuite, assignmentService(project, requestedSuite).get().assignment());
        }
    }

    private static void registerPartTasks(Project project, CiPartSuite suite, CiPartAssignment assignment, CiPartsExtension extension) {
        if (suite.versioned() == false) {
            for (int part = 1; part <= assignment.parts(); part++) {
                registerPartTask(project, suite, assignment, extension, Keys.NONE, part);
            }
            return;
        }
        Pattern partTask = Pattern.compile("^v(" + CiPartSuite.VERSION_REGEX + ")#" + suite.partTaskPrefix() + "(\\d+)$");
        project.getTasks().addRule("Pattern: v<BWC version>#" + suite.partTaskPrefix() + "<part>", name -> {
            Matcher matcher = partTask.matcher(name);
            if (matcher.matches()) {
                int part = Integer.parseInt(matcher.group(2));
                if (part >= 1 && part <= assignment.parts()) {
                    requireKnownBwcVersion(project, name, matcher.group(1));
                    // realized here: the lookup that fired the rule only finds tasks that exist, not registered ones
                    registerPartTask(project, suite, assignment, extension, new Keys(matcher.group(1)), part).get();
                }
            }
        });
    }

    /**
     * Fails the request of {@code taskName} if the build has no BWC tasks for {@code version}: its part task would run
     * nothing and pass, so a mistyped or stale version (a pipeline's {@code $BWC_VERSION} after the version was dropped, say)
     * would hide that no BWC tests ran. Checked against the build's own version list rather than other projects' tasks,
     * which a project may not inspect with isolated projects. Builds without the build parameters service, like plugin
     * tests, are not checked.
     */
    private static void requireKnownBwcVersion(Project project, String taskName, String version) {
        if (project.getGradle().getSharedServices().getRegistrations().findByName(BUILD_PARAMS_SERVICE_NAME) == null) {
            return;
        }
        Set<Version> known = knownBwcVersions(loadBuildParams(project).get().getBwcVersions());
        if (known.contains(Version.fromString(version)) == false) {
            throw new IllegalArgumentException(
                "Cannot run [" + taskName + "]: [" + version + "] is not a BWC version of this build, which has " + known
            );
        }
    }

    /**
     * The versions {@code v<version>#bwcTest} tasks can exist for: projects register them for the wire or the index
     * compatible versions ({@link BwcVersions#withWireCompatible}, {@link BwcVersions#withIndexCompatible}).
     */
    static Set<Version> knownBwcVersions(BwcVersions bwcVersions) {
        Set<Version> known = new TreeSet<>(bwcVersions.getIndexCompatible());
        known.addAll(bwcVersions.getWireCompatible());
        return known;
    }

    private static TaskProvider<Task> registerPartTask(
        Project project,
        CiPartSuite suite,
        CiPartAssignment assignment,
        CiPartsExtension extension,
        Keys keys,
        int part
    ) {
        boolean home = assignment.homePart(project.getPath()) == part;
        List<String> roots = assignment.rootTasks(project.getPath(), suite.rootTask()).stream().map(keys::taskName).toList();
        return project.getTasks().register(keys.taskName(suite.partTaskPrefix() + part), t -> {
            t.setGroup(LifecycleBasePlugin.VERIFICATION_GROUP);
            t.setDescription("Runs " + roots + " if CI part " + part + " of " + assignment.parts() + " holds this project.");
            if (home) {
                // Most projects have no bcUpgradeTest or bwcTest; their part tasks are empty. A project that has the root
                // tasks but that the assignment does not place still runs them here, in the part its path hashes to; this
                // is the one place that warns about that, for every suite.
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
                        warnUnplaced(project, suite, part);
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
     * Part tasks are what CI runs, so only then are test tasks that start clusters limited by {@link CiHeavyTestThrottle}:
     * by their forks when the assignment has a fork budget, else by count to half the workers. Other builds (a
     * developer's, say) are not throttled and keep their forks.
     */
    private void throttleHeavyTests(Project project, CiPartSuite suite, CiPartAssignment assignment) {
        Provider<String> override = getProviders().systemProperty(CiHeavyTestThrottle.MAX_PARALLEL_PROPERTY);
        if (override.isPresent() || assignment.forkBudget().isEmpty()) {
            int maxWorkers = project.getGradle().getStartParameter().getMaxWorkerCount();
            int limit = override.isPresent() ? Integer.parseInt(override.get()) : CiHeavyTestThrottle.defaultLimit(maxWorkers);
            if (limit < 0) {
                throw new IllegalArgumentException(CiHeavyTestThrottle.MAX_PARALLEL_PROPERTY + " must not be negative but was " + limit);
            }
            if (limit > 0) {
                Provider<CiHeavyTestThrottle> throttle = registerThrottle(project, CiHeavyTestThrottle.FLAT_NAME, limit);
                project.getTasks().withType(Test.class).configureEach(test -> {
                    if (CiHeavyTestThrottle.isHeavy(test.getName())) {
                        test.usesService(throttle);
                    }
                });
            }
            return;
        }
        List<Integer> budget = assignment.forkBudget();
        List<Provider<CiHeavyTestThrottle>> layers = new ArrayList<>();
        for (int layer = 1; layer <= budget.size(); layer++) {
            layers.add(registerThrottle(project, CiHeavyTestThrottle.layerName(layer), budget.get(layer - 1)));
        }
        project.getTasks().withType(Test.class).configureEach(test -> {
            if (CiHeavyTestThrottle.isHeavy(test.getName())) {
                int forks = assignment.forksOf(keysOf(suite, test.getName()).key(test.getPath()));
                layers.subList(0, forks).forEach(test::usesService);
                warnAboveReservedForks(test, forks);
            }
        });
        // The test plugins set maxParallelForks in configure actions of their own, registered when they are applied,
        // which is after this plugin (applied with lifecycle-base); only actions registered after theirs run after
        // them. A build script's own maxParallelForks still comes later and wins.
        Action<Plugin<?>> setForks = plugin -> project.getTasks().withType(Test.class).configureEach(test -> {
            if (CiHeavyTestThrottle.isHeavy(test.getName())) {
                test.setMaxParallelForks(assignment.forksOf(keysOf(suite, test.getName()).key(test.getPath())));
            }
        });
        project.getPlugins().withType(ElasticsearchTestBasePlugin.class, setForks::execute);
        project.getPlugins().withType(RestTestBasePlugin.class, setForks::execute);
    }

    private static Provider<CiHeavyTestThrottle> registerThrottle(Project project, String name, int capacity) {
        return project.getGradle()
            .getSharedServices()
            .registerIfAbsent(name, CiHeavyTestThrottle.class, spec -> spec.getMaxParallelUsages().set(capacity));
    }

    /** The keys of a test task of {@code suite}: those of its BWC version for a versioned suite's {@code v<version>#} task. */
    private static Keys keysOf(CiPartSuite suite, String taskName) {
        if (suite.versioned()) {
            Matcher matcher = VERSIONED_TASK_NAME.matcher(taskName);
            if (matcher.find()) {
                return new Keys(matcher.group(1));
            }
        }
        return Keys.NONE;
    }

    /**
     * Warns when a task runs more forks than its share of the fork budget, which happens when its build script sets
     * {@code maxParallelForks} above what the assignment gives it: the budget then undercounts the leases such tasks
     * hold. Fewer forks than reserved only leave some of the budget unused.
     */
    private static void warnAboveReservedForks(Test test, int reserved) {
        test.doFirst(new Action<Task>() {
            @Override
            public void execute(Task task) {
                int forks = ((Test) task).getMaxParallelForks();
                if (forks > reserved) {
                    task.getLogger()
                        .warn(
                            "[{}] runs {} forks but the CI fork budget reserves {} for it; regenerate the assignment, see "
                                + ".ci/test-parts/README.md.",
                            task.getPath(),
                            forks,
                            reserved
                        );
                }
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

    /**
     * The parts named by part task requests of {@code suite}, e.g. {@code checkPart3} or {@code :server:checkPart3}, of
     * any BWC version for a versioned suite, e.g. {@code v9.1.0#bwcTestPart3}.
     */
    static Set<Integer> requestedParts(CiPartSuite suite, List<String> taskNames) {
        Pattern pattern = suite.partTaskPattern();
        Set<Integer> parts = new TreeSet<>();
        for (String name : taskNames) {
            Matcher matcher = pattern.matcher(name);
            if (matcher.find()) {
                parts.add(Integer.parseInt(matcher.group(2)));
            }
        }
        return parts;
    }
}
