/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Generates a {@link CiPartAssignment} that balances historical durations across CI parts, one whole project at a time.
 *
 * <p>Projects are placed longest first onto the part where they finish earliest under a simple model of one CI job: a
 * part runs {@code workers} tasks at a time, so it takes at least its total work divided by {@code workers}, and at least
 * as long as its longest chain of work that cannot run in parallel, and with {@link Config#heavyTestLimit()}, at least
 * its test tasks that start clusters divided by that limit (see {@link CiHeavyTestThrottle}). Without the configuration
 * cache Gradle runs the tasks of one project one at a time, so a project is one such chain; with it
 * ({@link Config#parallelProjectTasks()}), the project's test tasks run in parallel and its longest test task is the
 * chain.
 *
 * <p>With {@link Config#leases()}, the model counts Gradle worker leases instead of tasks: every test JVM (fork) holds a
 * lease, and a part has only {@code --max-workers} of them. A test task's work is then its lease time, the summed
 * duration of its test classes ({@link Durations#leases()}), which for a task with many forks is far more than its wall
 * time; a part takes at least its total lease time divided by {@code leases}. With a {@link Config#forkBudget()} too, the
 * planner also sizes the forks of each test task that starts clusters ({@link CiPartAssignment#forks()}), which bounds its
 * chain (lease time / forks) and its share of the budget ({@link CiHeavyTestThrottle}).
 *
 * <p>The result depends only on the inputs: projects are visited in a fixed order and ties broken by part number.
 */
public final class CiPartPlanner {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * Hand-maintained planner input ({@code .ci/test-parts/config.json}).
     *
     * @param parts                number of CI parts
     * @param workers              effective parallel tasks per CI part (calibrated from CI timelines)
     * @param parallelProjectTasks whether the part jobs run tasks of one project in parallel (they use the configuration
     *                             cache)
     * @param heavyTestLimit       test tasks that start clusters a part runs at once ({@link CiHeavyTestThrottle});
     *                             0 for no limit beyond {@code workers}
     * @param roots                for a suite whose projects do not all share one root task, the projects in the suite
     *                             and the tasks each one's home part runs ({@link CiPartAssignment#roots()}); only these
     *                             projects are placed
     * @param placeWithoutDurations projects to place even if the durations have none of their work, at 0 s: ones whose
     *                              root task runs no test tasks, so the exporter never measures them, but that would
     *                              otherwise be left to the hash of their path and warned about by every run
     * @param leases               worker leases a part keeps busy on average (its {@code --max-workers} times the measured
     *                             utilization); when positive, work is counted in lease time and divided by this instead of
     *                             {@code workers}. 0 keeps the task-time model
     * @param forkBudget           with {@code leases}: the capacity of each layer of the fork budget for test tasks that start
     *                             clusters (see {@link CiHeavyTestThrottle}); its sum replaces {@code heavyTestLimit}, and its
     *                             length is the most forks such a task gets. Empty for no budget
     * @param forkTargetSeconds    with a {@code forkBudget}: a test task that starts clusters gets one fork per this much lease
     *                             time, up to the budget's length and its number of test classes
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Config(
        @JsonProperty("parts") int parts,
        @JsonProperty("workers") int workers,
        @JsonProperty("parallelProjectTasks") boolean parallelProjectTasks,
        @JsonProperty("heavyTestLimit") int heavyTestLimit,
        @JsonProperty("roots") Map<String, List<String>> roots,
        @JsonProperty("placeWithoutDurations") List<String> placeWithoutDurations,
        @JsonProperty("leases") int leases,
        @JsonProperty("forkBudget") List<Integer> forkBudget,
        @JsonProperty("forkTargetSeconds") int forkTargetSeconds
    ) {
        public Config {
            if (parts < 1 || workers < 1) {
                throw new IllegalArgumentException("parts and workers must be positive");
            }
            if (heavyTestLimit < 0) {
                throw new IllegalArgumentException("heavyTestLimit must not be negative");
            }
            roots = roots == null ? Map.of() : roots;
            placeWithoutDurations = placeWithoutDurations == null ? List.of() : placeWithoutDurations;
            forkBudget = forkBudget == null ? List.of() : List.copyOf(forkBudget);
            if (leases < 0 || forkTargetSeconds < 0) {
                throw new IllegalArgumentException("leases and forkTargetSeconds must not be negative");
            }
            if (forkBudget.isEmpty() == false && (leases == 0 || forkTargetSeconds == 0)) {
                throw new IllegalArgumentException("a fork budget needs leases and forkTargetSeconds");
            }
            if (forkBudget.stream().anyMatch(capacity -> capacity == null || capacity < 1)) {
                throw new IllegalArgumentException("every layer of the fork budget needs a positive capacity but was " + forkBudget);
            }
        }

        public Config(int parts, int workers, boolean parallelProjectTasks, int heavyTestLimit, Map<String, List<String>> roots) {
            this(parts, workers, parallelProjectTasks, heavyTestLimit, roots, List.of(), 0, List.of(), 0);
        }

        public Config(int parts, int workers, boolean parallelProjectTasks, int heavyTestLimit) {
            this(parts, workers, parallelProjectTasks, heavyTestLimit, Map.of());
        }

        public Config(int parts, int workers, boolean parallelProjectTasks) {
            this(parts, workers, parallelProjectTasks, 0);
        }

        /** The sum of the fork budget's layers: the most forks test tasks that start clusters hold at once. */
        int forkBudgetTotal() {
            return forkBudget.stream().mapToInt(Integer::intValue).sum();
        }
    }

    /**
     * Median executed durations in seconds ({@code .ci/test-parts/durations.json}), exported from CI by
     * {@code .buildkite/scripts/ci-parts/export.ts}.
     *
     * @param tests    test task path to its duration
     * @param projects project path to the summed duration of its non-test tasks, without the ones its tests depend on
     *                 (compilation, jars)
     * @param overheads measured fixed cost of one execution of a test task that starts clusters (test JVM, cluster start,
     *                  suite setup): its duration minus its test classes' when they ran one after another
     * @param leases    test task path to the worker lease time of one execution of the whole task: the summed duration of
     *                  its test classes, since each runs in a fork that holds a lease (see {@link Config#leases()})
     * @param classes   test task path to its number of test classes, the most forks it can use
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Durations(
        @JsonProperty("tests") Map<String, Double> tests,
        @JsonProperty("projects") Map<String, Double> projects,
        @JsonProperty("overheads") Map<String, Double> overheads,
        @JsonProperty("leases") Map<String, Double> leases,
        @JsonProperty("classes") Map<String, Integer> classes
    ) {
        public Durations {
            tests = tests == null ? Map.of() : tests;
            projects = projects == null ? Map.of() : projects;
            overheads = overheads == null ? Map.of() : overheads;
            leases = leases == null ? Map.of() : leases;
            classes = classes == null ? Map.of() : classes;
        }

        public Durations(Map<String, Double> tests, Map<String, Double> projects) {
            this(tests, projects, Map.of(), Map.of(), Map.of());
        }

        /** The lease time of one execution of test task {@code taskPath}: measured, or its duration when there is no measurement. */
        double leaseSeconds(String taskPath) {
            Double measured = leases.get(taskPath);
            return measured != null ? measured : tests.getOrDefault(taskPath, 0.0);
        }
    }

    /**
     * One project's work.
     *
     * @param seconds all of its work (in lease time with {@link Config#leases()})
     * @param chain   the part of it that runs one task after another
     * @param heavy   the part of it in test tasks that start clusters
     * @param layers  with a {@link Config#forkBudget()}: per layer of the budget (index 0 is layer 1), how long its test
     *                tasks that start clusters hold that layer, which is their chain for every layer up to their forks
     */
    private record Unit(String project, double seconds, double chain, double heavy, double[] layers) {}

    /** The model's state of every part while projects are placed. */
    private static final class Parts {
        private final double[] load;
        private final double[] heavyLoad;
        /** Per part and layer of the fork budget, how long test tasks hold that layer. */
        private final double[][] layerLoad;
        private final List<Integer> layerCapacity;
        private final double[] chain;
        /** What a part's load is divided by: tasks it runs at once, or with the lease model, leases it keeps busy. */
        private final int workers;
        /** What a part's load in test tasks that start clusters is divided by; 0 for no such bound. */
        private final int heavyTestLimit;

        Parts(Config config) {
            load = new double[config.parts()];
            heavyLoad = new double[config.parts()];
            layerCapacity = config.forkBudget();
            layerLoad = new double[config.parts()][layerCapacity.size()];
            chain = new double[config.parts()];
            workers = config.leases() > 0 ? config.leases() : config.workers();
            heavyTestLimit = config.forkBudget().isEmpty() ? config.heavyTestLimit() : config.forkBudgetTotal();
        }

        int count() {
            return load.length;
        }

        double finish(int part) {
            return Math.max(finish(load[part], heavyLoad[part], chain[part]), layerFinish(part, null));
        }

        /** The finish time of {@code part} if {@code unit} were placed on it. */
        double finishWith(Unit unit, int part) {
            return Math.max(
                finish(load[part] + unit.seconds(), heavyLoad[part] + unit.heavy(), Math.max(chain[part], unit.chain())),
                layerFinish(part, unit)
            );
        }

        /**
         * The least time {@code part} takes for its tasks to take turns on each layer of the fork budget (with
         * {@code unit} too, unless null): a layer with capacity c runs at most c of the tasks that use it at once.
         */
        private double layerFinish(int part, Unit unit) {
            double finish = 0;
            for (int layer = 0; layer < layerCapacity.size(); layer++) {
                double held = layerLoad[part][layer] + (unit == null ? 0 : unit.layers()[layer]);
                finish = Math.max(finish, held / layerCapacity.get(layer));
            }
            return finish;
        }

        private double finish(double partLoad, double partHeavyLoad, double longestChain) {
            double finish = Math.max(partLoad / workers, longestChain);
            return heavyTestLimit > 0 ? Math.max(finish, partHeavyLoad / heavyTestLimit) : finish;
        }

        void place(Unit unit, int part) {
            load[part] += unit.seconds();
            heavyLoad[part] += unit.heavy();
            chain[part] = Math.max(chain[part], unit.chain());
            for (int layer = 0; layer < layerCapacity.size(); layer++) {
                layerLoad[part][layer] += unit.layers()[layer];
            }
        }
    }

    private CiPartPlanner() {}

    public static Config parseConfig(String json) {
        return read(json, Config.class);
    }

    public static Durations parseDurations(String json) {
        return read(json, Durations.class);
    }

    private static <T> T read(String json, Class<T> type) {
        try {
            return MAPPER.readValue(json, type);
        } catch (IOException e) {
            throw new UncheckedIOException("Invalid " + type.getSimpleName(), e);
        }
    }

    public static CiPartAssignment plan(Config config, Durations durations) {
        Map<String, Integer> forks = forks(config, durations);
        Parts parts = new Parts(config);
        Map<String, Integer> projects = new TreeMap<>();
        List<Unit> units = new ArrayList<>(units(forks, config, durations));
        units.sort(Comparator.comparingDouble(Unit::seconds).reversed().thenComparing(Unit::project));
        for (Unit unit : units) {
            int part = bestPart(unit, parts);
            parts.place(unit, part);
            projects.put(unit.project(), part + 1);
        }
        return new CiPartAssignment(config.parts(), projects, config.roots(), forks, config.forkBudget());
    }

    /**
     * The forks of each test task that starts clusters, with a {@link Config#forkBudget()}: one per
     * {@link Config#forkTargetSeconds()} of lease time, at least one, and at most the budget's length and the task's number
     * of test classes, since a fork with no class to run is never started.
     */
    static Map<String, Integer> forks(Config config, Durations durations) {
        Map<String, Integer> forks = new TreeMap<>();
        if (config.forkBudget().isEmpty()) {
            return forks;
        }
        for (String taskPath : new TreeMap<>(durations.tests()).keySet()) {
            if (inSuite(config, projectOf(taskPath)) == false || isHeavy(taskPath) == false) {
                continue;
            }
            int count = (int) Math.ceil(durations.leaseSeconds(taskPath) / config.forkTargetSeconds());
            count = Math.min(count, config.forkBudget().size());
            Integer classes = durations.classes().get(taskPath);
            if (classes != null) {
                count = Math.min(count, classes);
            }
            if (ranSerially(taskPath, durations)) {
                count = 1;
            }
            forks.put(taskPath, Math.max(1, count));
        }
        return forks;
    }

    /**
     * Whether a test task ran its classes one at a time, judging by a duration close to its lease time: its build
     * script limits its forks (a shared cluster, say), so more forks would only be reserved and never used.
     */
    static boolean ranSerially(String taskPath, Durations durations) {
        Double lease = durations.leases().get(taskPath);
        Double seconds = durations.tests().get(taskPath);
        return lease != null && seconds != null && lease > 0 && seconds >= SERIAL_SHARE * lease;
    }

    /** A test task whose duration is at least this share of its lease time ran its classes one at a time. */
    static final double SERIAL_SHARE = 0.9;

    private static boolean isHeavy(String taskPath) {
        return CiHeavyTestThrottle.isHeavy(taskPath.substring(taskPath.lastIndexOf(':') + 1));
    }

    /**
     * Estimated duration in minutes of each part under the planner's model (index 0 is part 1). Useful to
     * review a generated assignment; it ignores fixed per-job overhead such as checkout and compilation.
     */
    public static double[] estimatedMinutes(CiPartAssignment assignment, Config config, Durations durations) {
        Parts parts = new Parts(config);
        for (Unit unit : units(assignment.forks(), config, durations)) {
            parts.place(unit, assignment.homePart(unit.project()) - 1);
        }
        double[] minutes = new double[parts.count()];
        for (int i = 0; i < minutes.length; i++) {
            minutes[i] = parts.finish(i) / 60;
        }
        return minutes;
    }

    private static List<Unit> units(Map<String, Integer> forks, Config config, Durations durations) {
        boolean leaseModel = config.leases() > 0;
        int layerCount = config.forkBudget().size();
        Map<String, Double> seconds = new TreeMap<>();
        durations.projects().forEach((project, projectSeconds) -> {
            if (inSuite(config, project)) {
                seconds.put(project, projectSeconds);
            }
        });
        // a project in the suite still has a home part, even without durations
        config.roots().keySet().forEach(project -> seconds.putIfAbsent(project, 0.0));
        config.placeWithoutDurations()
            .stream()
            .filter(project -> inSuite(config, project))
            .forEach(project -> seconds.putIfAbsent(project, 0.0));
        Map<String, Double> longestTest = new TreeMap<>();
        Map<String, Double> heavySeconds = new TreeMap<>();
        Map<String, double[]> projectLayers = new TreeMap<>();
        for (Map.Entry<String, Double> e : new TreeMap<>(durations.tests()).entrySet()) {
            String taskPath = e.getKey();
            String project = projectOf(taskPath);
            if (inSuite(config, project) == false) {
                continue;
            }
            // with the lease model a task's work is its lease time; its wall time only matters as a chain
            double leaseRatio = leaseModel && e.getValue() > 0 ? durations.leaseSeconds(taskPath) / e.getValue() : 1.0;
            double load = e.getValue() * leaseRatio;
            Integer taskForks = forks.get(taskPath);
            double chain = chain(taskPath, e.getValue(), load, taskForks, durations);
            seconds.merge(project, load, Double::sum);
            longestTest.merge(project, chain, Math::max);
            heavySeconds.merge(project, isHeavy(taskPath) ? load : 0.0, Double::sum);
            addLayers(projectLayers.computeIfAbsent(project, k -> new double[layerCount]), taskForks, chain);
        }
        List<Unit> units = new ArrayList<>();
        seconds.forEach((project, total) -> {
            double chain = config.parallelProjectTasks() ? longestTest.getOrDefault(project, 0.0) : total;
            double[] layers = projectLayers.getOrDefault(project, new double[layerCount]);
            units.add(new Unit(project, total, chain, heavySeconds.getOrDefault(project, 0.0), layers));
        });
        return units;
    }

    /** A sized test task with {@code forks} forks holds layers 1 to {@code forks} of the fork budget for its whole chain. */
    private static void addLayers(double[] layers, Integer forks, double chain) {
        if (forks != null) {
            // an assignment planned with a longer budget than the config's has forks on layers the config doesn't bound
            for (int layer = 0; layer < Math.min(forks, layers.length); layer++) {
                layers[layer] += chain;
            }
        }
    }

    /**
     * How long a test task takes from start to end: its measured duration, or with planner-sized forks and a measured
     * lease time, its lease time spread over those forks plus its fixed cost, since its measured duration was taken with
     * however many forks it had then. With one fork it takes at least its measured duration: that run was serial too, or
     * had more forks.
     */
    private static double chain(String taskPath, double seconds, double load, Integer forks, Durations durations) {
        if (forks == null || durations.leases().containsKey(taskPath) == false) {
            return seconds;
        }
        double spread = load / forks + Math.min(seconds, durations.overheads().getOrDefault(taskPath, 0.0));
        return forks == 1 ? Math.max(seconds, spread) : spread;
    }

    /** Whether {@code project} is placed: every project, unless the suite lists its projects in {@link Config#roots()}. */
    private static boolean inSuite(Config config, String project) {
        return config.roots().isEmpty() || config.roots().containsKey(project);
    }

    private static int bestPart(Unit unit, Parts parts) {
        int best = 0;
        double bestFinish = Double.MAX_VALUE;
        for (int part = 0; part < parts.count(); part++) {
            double finish = parts.finishWith(unit, part);
            if (finish < bestFinish - 1e-9 || (Math.abs(finish - bestFinish) <= 1e-9 && parts.load[part] < parts.load[best])) {
                best = part;
                bestFinish = finish;
            }
        }
        return best;
    }

    /** The project path of a task path, e.g. {@code :server} for {@code :server:test} and {@code :} for {@code :test}. */
    static String projectOf(String taskPath) {
        int colon = taskPath.lastIndexOf(':');
        return colon <= 0 ? ":" : taskPath.substring(0, colon);
    }
}
