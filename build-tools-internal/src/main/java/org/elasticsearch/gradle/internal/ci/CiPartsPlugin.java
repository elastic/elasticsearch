/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.elasticsearch.gradle.internal.ElasticsearchTestBasePlugin;
import org.elasticsearch.gradle.internal.test.rest.RestTestBasePlugin;
import org.gradle.api.Action;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.Task;
import org.gradle.api.provider.Provider;
import org.gradle.api.provider.ProviderFactory;
import org.gradle.api.specs.Spec;
import org.gradle.api.tasks.TaskProvider;
import org.gradle.api.tasks.testing.Test;
import org.gradle.language.base.plugins.LifecycleBasePlugin;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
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
 *
 * <p>The BWC suite ({@code v<version>#bwcTestPartN}) splits {@code v<version>#bwcTest} for whichever BWC version is
 * requested. Its part tasks are created by a task rule, since the versions differ between branches, and one assignment
 * serves every version: its keys name the version {@value #VERSION_PLACEHOLDER}, for example
 * {@code :qa:rolling-upgrade:v{V}#bwcTest}. Some BWC test tasks depend on other test tasks of their project (rolling
 * upgrade's {@code bwcTest} on its {@code yamlBwcTest}); like every test task that is not split, those only run in their
 * project's home part, even where a part runs a shard of the task that depends on them.
 */
public abstract class CiPartsPlugin implements Plugin<Project> {

    public static final String ASSIGNMENT_FILE = ".ci/test-parts/assignment.json";
    public static final String CHECK_PART_TASK_PREFIX = "checkPart";
    public static final String BC_UPGRADE_ASSIGNMENT_FILE = ".ci/test-parts/bc-upgrade/assignment.json";
    public static final String BC_UPGRADE_PART_TASK_PREFIX = "bcUpgradeTestPart";
    public static final String ESQL_RELEASE_ASSIGNMENT_FILE = ".ci/test-parts/esql-release/assignment.json";
    public static final String ESQL_RELEASE_PART_TASK_PREFIX = "releaseTestCheckEsqlPart";
    public static final String BWC_ASSIGNMENT_FILE = ".ci/test-parts/bwc/assignment.json";
    public static final String BWC_PART_TASK_PREFIX = "bwcTestPart";
    /** Stands for the BWC version in the BWC suite's assignment keys. */
    public static final String VERSION_PLACEHOLDER = "{V}";
    static final String REST_TESTS_SHARD_PROPERTY = "tests.rest.shard";
    private static final String VERSION_REGEX = "\\d+\\.\\d+\\.\\d+";
    /** The BWC version a task name starts with, as in {@code v9.1.0#bwcTest}. */
    private static final Pattern VERSIONED_TASK_NAME = Pattern.compile("^v(" + VERSION_REGEX + ")#");

    /**
     * A set of part tasks: {@code <taskPrefix>N} runs the share of {@code rootTask} that the assignment in
     * {@code assignmentFile} gives part N, and, if {@code assembles}, the home part also runs {@code assemble} when
     * {@link CiPartsExtension#getIncludeAssemble()} asks for it. A suite without a {@code rootTask} takes each project's
     * tasks from {@link CiPartAssignment#roots()}. A {@code versioned} suite has a set of part tasks per BWC version:
     * {@code v<version>#<taskPrefix>N} runs part N of {@code v<version>#<rootTask>}. Which projects are in a suite: see
     * {@link #inSuite}.
     */
    record Suite(String taskPrefix, String rootTask, String assignmentFile, boolean assembles, boolean everyProject, boolean versioned) {
        /** Matches a requested part task: group 1 is the version ("" for a suite without versions), group 2 the part. */
        Pattern partTaskPattern() {
            return Pattern.compile("(?:^|:)" + (versioned ? "v(" + VERSION_REGEX + ")#" : "()") + taskPrefix + "(\\d+)$");
        }
    }

    /**
     * Turns the task paths and names of one BWC version into assignment keys and back. For a suite without versions
     * ({@code version} empty) keys are the task paths.
     */
    record Keys(String version) {
        static final Keys NONE = new Keys("");

        String key(String taskPath) {
            return version.isEmpty() ? taskPath : taskPath.replace(":v" + version + "#", ":v" + VERSION_PLACEHOLDER + "#");
        }

        String path(String key) {
            return version.isEmpty() ? key : key.replace(":v" + VERSION_PLACEHOLDER + "#", ":v" + version + "#");
        }

        /** The task name of this version for a root task name, e.g. {@code v9.1.0#bwcTest} for {@code bwcTest}. */
        String taskName(String name) {
            return version.isEmpty() ? name : "v" + version + "#" + name;
        }
    }

    static final Suite CHECK = new Suite(CHECK_PART_TASK_PREFIX, LifecycleBasePlugin.CHECK_TASK_NAME, ASSIGNMENT_FILE, true, true, false);
    static final Suite BC_UPGRADE = new Suite(BC_UPGRADE_PART_TASK_PREFIX, "bcUpgradeTest", BC_UPGRADE_ASSIGNMENT_FILE, true, false, false);
    // the ES|QL release test jobs are release builds that only test, so they never assemble
    static final Suite ESQL_RELEASE = new Suite(ESQL_RELEASE_PART_TASK_PREFIX, null, ESQL_RELEASE_ASSIGNMENT_FILE, false, false, false);
    static final Suite BWC = new Suite(BWC_PART_TASK_PREFIX, "bwcTest", BWC_ASSIGNMENT_FILE, false, false, true);
    static final List<Suite> SUITES = List.of(CHECK, BC_UPGRADE, ESQL_RELEASE, BWC);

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
            Map<String, Set<Integer>> requested = requestedPartsByVersion(suite, taskNames);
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
            throttleHeavyTests(project, requestedSuite, assignmentService(project, requestedSuite).get().assignment());
        }
    }

    private static void registerPartTasks(Project project, Suite suite, CiPartAssignment assignment, CiPartsExtension extension) {
        if (suite.versioned() == false) {
            for (int part = 1; part <= assignment.parts(); part++) {
                registerPartTask(project, suite, assignment, extension, Keys.NONE, part);
            }
            return;
        }
        Pattern partTask = Pattern.compile("^v(" + VERSION_REGEX + ")#" + suite.taskPrefix() + "(\\d+)$");
        project.getTasks().addRule("Pattern: v<BWC version>#" + suite.taskPrefix() + "<part>", name -> {
            Matcher matcher = partTask.matcher(name);
            if (matcher.matches()) {
                int part = Integer.parseInt(matcher.group(2));
                if (part >= 1 && part <= assignment.parts()) {
                    // realized here: the lookup that fired the rule only finds tasks that exist, not registered ones
                    registerPartTask(project, suite, assignment, extension, new Keys(matcher.group(1)), part).get();
                }
            }
        });
    }

    private static TaskProvider<Task> registerPartTask(
        Project project,
        Suite suite,
        CiPartAssignment assignment,
        CiPartsExtension extension,
        Keys keys,
        int part
    ) {
        boolean home = assignment.homePart(project.getPath()) == part;
        List<String> roots = assignment.rootTasks(project.getPath(), suite.rootTask()).stream().map(keys::taskName).toList();
        List<String> splitTasks = splitTaskKeys(project, assignment);
        return project.getTasks().register(keys.taskName(suite.taskPrefix() + part), t -> {
            t.setGroup(LifecycleBasePlugin.VERIFICATION_GROUP);
            t.setDescription("Runs the share of " + roots + " that CI part " + part + " of " + assignment.parts() + " holds.");
            if (home) {
                // most projects have no bcUpgradeTest or bwcTest; their part tasks are empty (but for assemble below)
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
            if (splitTasks.isEmpty() == false) {
                t.dependsOn((Callable<List<String>>) () -> splitTasksInPart(project, assignment, keys, splitTasks, part));
            }
        });
    }

    /** The tasks of {@code names} that {@code project} has. */
    private static List<String> existing(Project project, List<String> names) {
        Set<String> existing = project.getTasks().getNames();
        return names.stream().filter(existing::contains).toList();
    }

    private static void configureRequestedParts(
        Project project,
        Suite suite,
        CiPartAssignment assignment,
        Map<String, Set<Integer>> requested
    ) {
        if (inSuite(suite, assignment, project.getPath()) == false) {
            return;
        }
        int home = assignment.homePart(project.getPath());
        Set<Integer> anyVersion = new TreeSet<>();
        requested.values().forEach(anyVersion::addAll);
        if (anyVersion.contains(home) && assignment.places(project.getPath()) == false) {
            warnUnplaced(project, suite, home);
        }
        project.getTasks().withType(Test.class).configureEach(test -> {
            Keys keys = Keys.NONE;
            Set<Integer> parts = anyVersion;
            if (suite.versioned()) {
                Matcher matcher = VERSIONED_TASK_NAME.matcher(test.getName());
                if (matcher.find()) {
                    keys = new Keys(matcher.group(1));
                    parts = requested.getOrDefault(keys.version(), Set.of());
                }
            }
            configureTest(test, assignment, keys, parts, parts.contains(home));
        });
    }

    /**
     * Whether {@code projectPath} is in {@code suite}: the projects its assignment lists in {@link CiPartAssignment#roots()}
     * if it lists any, else every project for a suite of every project, else the projects its assignment places. Only a
     * project in the suite has its test tasks limited to its home part: a project outside it can still have test tasks that
     * a project in the suite depends on, which then run wherever they are needed. Placing such a project by the hash of its
     * path would skip them in every part but one, possibly one that does not need them.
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

    /**
     * Part tasks are what CI runs, so only then are test tasks that start clusters limited by {@link CiHeavyTestThrottle}:
     * by their forks when the assignment has a fork budget, else by count to half the workers. Other builds (a
     * developer's, say) are not throttled and keep their forks.
     */
    private void throttleHeavyTests(Project project, Suite suite, CiPartAssignment assignment) {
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
    private static Keys keysOf(Suite suite, String taskName) {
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

    /** The assignment keys of this project's test tasks that the assignment splits. */
    static List<String> splitTaskKeys(Project project, CiPartAssignment assignment) {
        String prefix = project.getPath().equals(":") ? ":" : project.getPath() + ":";
        List<String> keys = new ArrayList<>();
        for (String key : assignment.splits().keySet()) {
            if (key.startsWith(prefix) && key.indexOf(':', prefix.length()) < 0) {
                keys.add(key);
            }
        }
        return keys;
    }

    /**
     * The names of the split test tasks of {@code project} with a shard in {@code part}. Only ones that exist: a task removed
     * or renamed since the assignment was generated (or a BWC task this version does not have) is left out rather than
     * failing the build.
     */
    private static List<String> splitTasksInPart(
        Project project,
        CiPartAssignment assignment,
        Keys keys,
        List<String> splitTasks,
        int part
    ) {
        Set<String> existing = project.getTasks().getNames();
        return splitTasks.stream()
            .filter(key -> assignment.shardsInParts(key, Set.of(part)).isEmpty() == false)
            .map(key -> keys.path(key).substring(keys.path(key).lastIndexOf(':') + 1))
            .filter(existing::contains)
            .toList();
    }

    static void configureTest(Test test, CiPartAssignment assignment, Keys keys, Set<Integer> requested, boolean homeRequested) {
        String key = keys.key(test.getPath());
        CiPartAssignment.Split split = assignment.split(key);
        if (split == null) {
            if (homeRequested == false) {
                test.onlyIf("its project runs in another CI part", new Never());
            }
            return;
        }
        Set<Integer> shards = assignment.shardsInParts(key, requested);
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

    /**
     * The parts named by part task requests of {@code suite}, e.g. {@code checkPart3} or {@code :server:checkPart3}, of
     * any BWC version for a versioned suite.
     */
    static Set<Integer> requestedParts(Suite suite, List<String> taskNames) {
        Set<Integer> parts = new TreeSet<>();
        requestedPartsByVersion(suite, taskNames).values().forEach(parts::addAll);
        return parts;
    }

    /**
     * The parts named by part task requests of {@code suite} by BWC version, e.g. {@code v9.1.0#bwcTestPart3}; a suite
     * without versions has them under {@code ""}.
     */
    static Map<String, Set<Integer>> requestedPartsByVersion(Suite suite, List<String> taskNames) {
        Pattern pattern = suite.partTaskPattern();
        Map<String, Set<Integer>> parts = new TreeMap<>();
        for (String name : taskNames) {
            Matcher matcher = pattern.matcher(name);
            if (matcher.find()) {
                parts.computeIfAbsent(matcher.group(1), v -> new TreeSet<>()).add(Integer.parseInt(matcher.group(2)));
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
