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
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Generates a {@link CiPartAssignment} that balances historical durations across CI parts: whole projects, and the
 * shards of test tasks too long to run in one part.
 *
 * <p>Each unit (a project's work apart from its split test tasks, or one shard of a split test task) is placed longest
 * first onto the part where it finishes earliest under a simple model of one CI job: a part runs {@code workers} tasks at
 * a time, so it takes at least its total work divided by {@code workers}, and at least as long as its longest chain of
 * work that cannot run in parallel, and with {@link Config#heavyTestLimit()}, at least its test tasks that start clusters
 * divided by that limit (see {@link CiHeavyTestThrottle}). Without the configuration cache Gradle runs the tasks of one project one at a time,
 * so all of a project's work in a part is one such chain; with it ({@link Config#parallelProjectTasks()}), the
 * project's test tasks run in parallel and its longest test task (or shard) is the chain. Every shard of a split test
 * task pays the task's fixed cost (a test JVM, cluster start-up, suite setup) again, so splitting further is not free,
 * and the shards of a task go to different parts while there are parts left, since a task is split so that its shards
 * run in parallel.
 *
 * <p>The planner also decides which test tasks to split and into how many shards, from the durations of the items
 * a task can be split by (its test classes or YAML files, see {@link Durations#items()}): the fewest shards whose
 * longest one, fixed cost included, fits {@link Config#shardTargetSeconds()}. Shards are estimated with the same
 * {@link CiShards} buckets the build uses to pick a shard's items, so one long item is never spread thin.
 *
 * <p>With {@link Config#leases()}, the model counts Gradle worker leases instead of tasks: every test JVM (fork) holds a
 * lease, and a part has only {@code --max-workers} of them. A test task's work is then its lease time, the summed
 * duration of its test classes ({@link Durations#leases()}), which for a task with many forks is far more than its wall
 * time; a part takes at least its total lease time divided by {@code leases}. With a {@link Config#forkBudget()} too, the
 * planner also sizes the forks of each test task that starts clusters ({@link CiPartAssignment#forks()}), which bounds its
 * chain (lease time / forks) and its share of the budget ({@link CiHeavyTestThrottle}).
 *
 * <p>The result depends only on the inputs: units are visited in a fixed order and ties broken by part number.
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
     * @param heavyTestLimit       test tasks that start clusters a part runs at once ({@link CiHeavyTestThrottle}); 0 for no
     *                             limit beyond {@code workers}
     * @param pinnedSplits         test tasks that always run as these shards, whatever their durations
     * @param shardOverheadSeconds the fixed cost of one execution of a split test task, for tasks without a measured
     *                             one in {@link Durations#overheads()}
     * @param shardTargetSeconds   the longest a shard of a split test task should take, fixed cost included; test tasks
     *                             with {@link Durations#items()} are split into the fewest shards that fit it. 0 splits
     *                             only the pinned tasks
     * @param maxShards            the most shards the planner splits a test task into
     * @param neverSplit           test tasks the planner must not split (for example one whose items are not all run
     *                             by CI)
     * @param roots                for a suite whose projects do not all share one root task, the projects in the suite
     *                             and the tasks each one's home part runs ({@link CiPartAssignment#roots()}); only these
     *                             projects are placed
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
        @JsonProperty("pinnedSplits") Map<String, CiPartAssignment.Split> pinnedSplits,
        @JsonProperty("shardOverheadSeconds") int shardOverheadSeconds,
        @JsonProperty("shardTargetSeconds") int shardTargetSeconds,
        @JsonProperty("maxShards") int maxShards,
        @JsonProperty("neverSplit") List<String> neverSplit,
        @JsonProperty("roots") Map<String, List<String>> roots,
        @JsonProperty("leases") int leases,
        @JsonProperty("forkBudget") List<Integer> forkBudget,
        @JsonProperty("forkTargetSeconds") int forkTargetSeconds
    ) {
        static final int DEFAULT_MAX_SHARDS = 8;

        public Config {
            if (parts < 1 || workers < 1) {
                throw new IllegalArgumentException("parts and workers must be positive");
            }
            if (heavyTestLimit < 0 || shardOverheadSeconds < 0 || shardTargetSeconds < 0 || maxShards < 0) {
                throw new IllegalArgumentException(
                    "heavyTestLimit, shardOverheadSeconds, shardTargetSeconds and maxShards must not be negative"
                );
            }
            pinnedSplits = pinnedSplits == null ? Map.of() : pinnedSplits;
            maxShards = maxShards == 0 ? DEFAULT_MAX_SHARDS : maxShards;
            neverSplit = neverSplit == null ? List.of() : neverSplit;
            roots = roots == null ? Map.of() : roots;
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

        public Config(
            int parts,
            int workers,
            boolean parallelProjectTasks,
            int heavyTestLimit,
            Map<String, CiPartAssignment.Split> pinnedSplits,
            int shardOverheadSeconds,
            int shardTargetSeconds,
            int maxShards,
            List<String> neverSplit,
            Map<String, List<String>> roots
        ) {
            this(
                parts,
                workers,
                parallelProjectTasks,
                heavyTestLimit,
                pinnedSplits,
                shardOverheadSeconds,
                shardTargetSeconds,
                maxShards,
                neverSplit,
                roots,
                0,
                List.of(),
                0
            );
        }

        /** The sum of the fork budget's layers: the most forks test tasks that start clusters hold at once. */
        int forkBudgetTotal() {
            return forkBudget.stream().mapToInt(Integer::intValue).sum();
        }

        public Config(
            int parts,
            int workers,
            boolean parallelProjectTasks,
            int heavyTestLimit,
            Map<String, CiPartAssignment.Split> pinnedSplits,
            int shardOverheadSeconds,
            int shardTargetSeconds,
            int maxShards,
            List<String> neverSplit
        ) {
            this(
                parts,
                workers,
                parallelProjectTasks,
                heavyTestLimit,
                pinnedSplits,
                shardOverheadSeconds,
                shardTargetSeconds,
                maxShards,
                neverSplit,
                Map.of()
            );
        }

        public Config(int parts, int workers, boolean parallelProjectTasks) {
            this(parts, workers, parallelProjectTasks, 0, Map.of(), 0, 0, 0, List.of());
        }
    }

    /**
     * Median executed durations in seconds ({@code .ci/test-parts/durations.json}), exported from CI by
     * {@code .buildkite/scripts/ci-parts/export.ts}. Only measured values: shard estimates are derived here.
     *
     * @param tests     test task path to the duration of one execution of the whole task
     * @param projects  project path to the summed duration of its non-test tasks, without the ones its tests depend
     *                  on (compilation, jars)
     * @param overheads optional measured fixed cost of one execution of a test task, paid again by every shard
     * @param items     for test tasks that could be split, the duration of each item a shard would run: top-level test
     *                  classes, or the YAML files of a single YAML suite
     * @param leases    test task path to the worker lease time of one execution of the whole task: the summed duration of
     *                  its test classes, since each runs in a fork that holds a lease (see {@link Config#leases()})
     * @param classes   test task path to its number of test classes, the most forks it can use
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Durations(
        @JsonProperty("tests") Map<String, Double> tests,
        @JsonProperty("projects") Map<String, Double> projects,
        @JsonProperty("overheads") Map<String, Double> overheads,
        @JsonProperty("items") Map<String, Items> items,
        @JsonProperty("leases") Map<String, Double> leases,
        @JsonProperty("classes") Map<String, Integer> classes
    ) {
        public Durations {
            tests = tests == null ? Map.of() : tests;
            projects = projects == null ? Map.of() : projects;
            overheads = overheads == null ? Map.of() : overheads;
            items = items == null ? Map.of() : items;
            leases = leases == null ? Map.of() : leases;
            classes = classes == null ? Map.of() : classes;
        }

        public Durations(Map<String, Double> tests, Map<String, Double> projects, Map<String, Double> overheads, Map<String, Items> items) {
            this(tests, projects, overheads, items, Map.of(), Map.of());
        }

        public Durations(Map<String, Double> tests, Map<String, Double> projects) {
            this(tests, projects, Map.of(), Map.of());
        }

        /** The lease time of one execution of test task {@code taskPath}: measured, or its duration when there is no measurement. */
        double leaseSeconds(String taskPath) {
            Double measured = leases.get(taskPath);
            return measured != null ? measured : tests.getOrDefault(taskPath, 0.0);
        }
    }

    /**
     * The durations of the items a test task's shards would run.
     *
     * @param by      what the items are, which is also how the task would be split
     * @param seconds item name (a top-level class name, or a YAML suite path {@code <api>/<file name>}) to duration
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Items(@JsonProperty("by") CiPartAssignment.SplitBy by, @JsonProperty("seconds") Map<String, Double> seconds) {
        public Items {
            if (by == null) {
                throw new IllegalArgumentException("items need a 'by' mode");
            }
            seconds = seconds == null ? Map.of() : seconds;
        }
    }

    /**
     * A placeable piece of work: a project's work apart from its split test tasks ({@code taskPath} null), or one shard of
     * a split test task.
     *
     * @param seconds all of its work (in lease time with {@link Config#leases()})
     * @param chain   with {@link Config#parallelProjectTasks()}, the part of it that runs one task after another
     * @param heavy   the part of it in test tasks that start clusters
     * @param layers  with a {@link Config#forkBudget()}: per layer of the budget (index 0 is layer 1), how long its test
     *                tasks that start clusters hold that layer, which is their chain for every layer up to their forks
     */
    private record Unit(
        String key,
        String project,
        String taskPath,
        int shard,
        double seconds,
        double chain,
        double heavy,
        double[] layers
    ) {}

    /** The model's state of every part while units are placed. */
    private static final class Parts {
        private final double[] load;
        private final double[] heavyLoad;
        /** Per part and layer of the fork budget, how long test tasks hold that layer. */
        private final double[][] layerLoad;
        private final List<Integer> layerCapacity;
        private final double[] chain;
        /** Per part, each project's work in it, which runs one task after another without parallel project tasks. */
        private final List<Map<String, Double>> projectWork = new ArrayList<>();
        /** What a part's load is divided by: tasks it runs at once, or with the lease model, leases it keeps busy. */
        private final int workers;
        private final boolean parallelProjectTasks;
        /** What a part's load in test tasks that start clusters is divided by; 0 for no such bound. */
        private final int heavyTestLimit;

        Parts(Config config) {
            load = new double[config.parts()];
            heavyLoad = new double[config.parts()];
            layerCapacity = config.forkBudget();
            layerLoad = new double[config.parts()][layerCapacity.size()];
            chain = new double[config.parts()];
            for (int i = 0; i < config.parts(); i++) {
                projectWork.add(new HashMap<>());
            }
            workers = config.leases() > 0 ? config.leases() : config.workers();
            parallelProjectTasks = config.parallelProjectTasks();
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
                finish(load[part] + unit.seconds(), heavyLoad[part] + unit.heavy(), Math.max(chain[part], chainWith(unit, part))),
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

        private double chainWith(Unit unit, int part) {
            return parallelProjectTasks ? unit.chain() : projectWork.get(part).getOrDefault(unit.project(), 0.0) + unit.seconds();
        }

        void place(Unit unit, int part) {
            chain[part] = Math.max(chain[part], chainWith(unit, part));
            load[part] += unit.seconds();
            heavyLoad[part] += unit.heavy();
            for (int layer = 0; layer < layerCapacity.size(); layer++) {
                layerLoad[part][layer] += unit.layers()[layer];
            }
            projectWork.get(part).merge(unit.project(), unit.seconds(), Double::sum);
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
        Map<String, CiPartAssignment.Split> splits = splits(config, durations);
        Map<String, Integer> forks = forks(config, durations, splits);
        Parts parts = new Parts(config);
        Map<String, Integer> projects = new TreeMap<>();
        Map<String, Integer> shards = new TreeMap<>();
        Map<String, Set<Integer>> shardParts = new HashMap<>();
        List<Unit> units = new ArrayList<>(units(splits, forks, config, durations));
        units.sort(Comparator.comparingDouble(Unit::seconds).reversed().thenComparing(Unit::key));
        for (Unit unit : units) {
            if (unit.taskPath() == null) {
                int part = bestPart(unit, parts, Set.of());
                parts.place(unit, part);
                projects.put(unit.project(), part + 1);
            } else {
                Set<Integer> taken = shardParts.computeIfAbsent(unit.taskPath(), k -> new HashSet<>());
                int part = bestPart(unit, parts, taken);
                parts.place(unit, part);
                shards.put(unit.key(), part + 1);
                taken.add(part);
            }
        }
        return new CiPartAssignment(config.parts(), projects, splits, shards, config.roots(), forks, config.forkBudget());
    }

    /**
     * The forks of each test task that starts clusters, with a {@link Config#forkBudget()}: one per
     * {@link Config#forkTargetSeconds()} of lease time (of one shard, for a split task), at least one, and at most the
     * budget's length and the task's number of test classes, since a fork with no class to run is never started.
     */
    static Map<String, Integer> forks(Config config, Durations durations, Map<String, CiPartAssignment.Split> splits) {
        Map<String, Integer> forks = new TreeMap<>();
        if (config.forkBudget().isEmpty()) {
            return forks;
        }
        for (String taskPath : new TreeMap<>(durations.tests()).keySet()) {
            if (inSuite(config, projectOf(taskPath)) == false || isHeavy(taskPath) == false) {
                continue;
            }
            CiPartAssignment.Split split = splits.get(taskPath);
            double lease = durations.leaseSeconds(taskPath) / (split == null ? 1 : split.count());
            int count = (int) Math.ceil(lease / config.forkTargetSeconds());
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
     * How every split test task is split: the pinned ones as configured, and each other task with item durations into
     * the fewest shards whose longest one, fixed cost included, fits {@link Config#shardTargetSeconds()}. When no count
     * up to {@link Config#maxShards()} fits (one item alone is too long), the count with the shortest longest shard wins,
     * the fewest shards on a tie. A task that fits as a whole is not split, and a count that leaves a shard without items
     * is never chosen: that shard would pay the fixed cost (start its clusters) to run nothing.
     */
    static Map<String, CiPartAssignment.Split> splits(Config config, Durations durations) {
        Map<String, CiPartAssignment.Split> splits = new TreeMap<>(config.pinnedSplits());
        if (config.shardTargetSeconds() == 0) {
            return splits;
        }
        Set<String> neverSplit = new HashSet<>(config.neverSplit());
        for (Map.Entry<String, Items> e : new TreeMap<>(durations.items()).entrySet()) {
            String taskPath = e.getKey();
            Double seconds = durations.tests().get(taskPath);
            if (seconds == null
                || splits.containsKey(taskPath)
                || neverSplit.contains(taskPath)
                || inSuite(config, projectOf(taskPath)) == false) {
                continue;
            }
            int count = shardCount(taskPath, seconds, e.getValue(), config, durations);
            if (count > 1) {
                splits.put(taskPath, new CiPartAssignment.Split(count, e.getValue().by()));
            }
        }
        return splits;
    }

    private static int shardCount(String taskPath, double seconds, Items items, Config config, Durations durations) {
        double overhead = overhead(taskPath, seconds, config, durations);
        double work = work(seconds, overhead);
        int best = 1;
        long bestLongest = Long.MAX_VALUE;
        for (int count = 1; count <= config.maxShards(); count++) {
            if (count > 1 && hasEmptyShard(items, count)) {
                continue;
            }
            double longest = overhead + Arrays.stream(shardWork(items, work, count)).max().orElse(0);
            if (longest <= config.shardTargetSeconds()) {
                return count;
            }
            if (Math.round(longest) < bestLongest) {
                best = count;
                bestLongest = Math.round(longest);
            }
        }
        return best;
    }

    /** Whether splitting {@code items} into {@code count} shards, by the buckets the build uses, leaves a shard without any. */
    static boolean hasEmptyShard(Items items, int count) {
        boolean[] used = new boolean[count];
        for (String item : items.seconds().keySet()) {
            used[CiShards.bucket(item, count)] = true;
        }
        for (boolean shardUsed : used) {
            if (shardUsed == false) {
                return true;
            }
        }
        return false;
    }

    /** The fixed cost of one execution of a test task: measured if there is a measurement, else the configured default. */
    private static double overhead(String taskPath, double seconds, Config config, Durations durations) {
        return Math.min(seconds, durations.overheads().getOrDefault(taskPath, (double) config.shardOverheadSeconds()));
    }

    /**
     * The work of a test task without its fixed cost. At least a fifth of the task, so that a fixed cost measured
     * higher than it really is cannot make the task look free to split.
     */
    private static double work(double seconds, double overhead) {
        return Math.max(seconds - overhead, 0.2 * seconds);
    }

    /**
     * The estimated work of each shard when {@code items} are split into {@code count} shards by the same buckets the
     * build uses: each shard's share of the task's work by its items' durations, and at least its longest item, since
     * one long class or file cannot be spread over shards.
     */
    static double[] shardWork(Items items, double work, int count) {
        double[] shards = new double[count];
        if (count == 1) {
            shards[0] = work;
            return shards;
        }
        double[] sum = new double[count];
        double[] longest = new double[count];
        double total = 0;
        for (Map.Entry<String, Double> item : new TreeMap<>(items.seconds()).entrySet()) {
            int shard = CiShards.bucket(item.getKey(), count);
            sum[shard] += item.getValue();
            longest[shard] = Math.max(longest[shard], item.getValue());
            total += item.getValue();
        }
        for (int shard = 0; shard < count; shard++) {
            shards[shard] = total > 0 ? Math.max(work * sum[shard] / total, longest[shard]) : work / count;
        }
        return shards;
    }

    /**
     * Estimated duration in minutes of each part under the planner's model (index 0 is part 1). Useful to
     * review a generated assignment; it ignores fixed per-job overhead such as checkout and compilation.
     */
    public static double[] estimatedMinutes(CiPartAssignment assignment, Config config, Durations durations) {
        Parts parts = new Parts(config);
        for (Unit unit : units(assignment.splits(), assignment.forks(), config, durations)) {
            int part = unit.taskPath() == null
                ? assignment.homePart(unit.project())
                : assignment.partOfShard(unit.taskPath(), unit.shard());
            parts.place(unit, part - 1);
        }
        double[] minutes = new double[parts.count()];
        for (int i = 0; i < minutes.length; i++) {
            minutes[i] = parts.finish(i) / 60;
        }
        return minutes;
    }

    private static List<Unit> units(
        Map<String, CiPartAssignment.Split> splits,
        Map<String, Integer> forks,
        Config config,
        Durations durations
    ) {
        boolean leaseModel = config.leases() > 0;
        Map<String, Double> projectSeconds = new TreeMap<>();
        durations.projects().forEach((project, seconds) -> {
            if (inSuite(config, project)) {
                projectSeconds.put(project, seconds);
            }
        });
        // a project in the suite still has a home part, even without durations
        config.roots().keySet().forEach(project -> projectSeconds.putIfAbsent(project, 0.0));
        Map<String, Double> longestTest = new TreeMap<>();
        Map<String, Double> heavySeconds = new TreeMap<>();
        int layerCount = config.forkBudget().size();
        Map<String, double[]> projectLayers = new TreeMap<>();
        List<Unit> units = new ArrayList<>();
        for (Map.Entry<String, Double> e : new TreeMap<>(durations.tests()).entrySet()) {
            String taskPath = e.getKey();
            String project = projectOf(taskPath);
            if (inSuite(config, project) == false) {
                continue;
            }
            CiPartAssignment.Split split = splits.get(taskPath);
            boolean heavy = isHeavy(taskPath);
            // with the lease model a task's work is its lease time; its wall time only matters as a chain
            double leaseRatio = leaseModel && e.getValue() > 0 ? durations.leaseSeconds(taskPath) / e.getValue() : 1.0;
            Integer taskForks = forks.get(taskPath);
            if (split == null) {
                double load = e.getValue() * leaseRatio;
                double chain = chain(taskPath, e.getValue(), load, taskForks, durations);
                projectSeconds.merge(project, load, Double::sum);
                longestTest.merge(project, chain, Math::max);
                heavySeconds.merge(project, heavy ? load : 0.0, Double::sum);
                double[] layers = projectLayers.computeIfAbsent(project, k -> new double[layerCount]);
                addLayers(layers, taskForks, chain);
                continue;
            }
            double overhead = overhead(taskPath, e.getValue(), config, durations);
            double work = work(e.getValue(), overhead);
            // estimates from the items' durations beat an even share, since one long class or file can dominate a
            // shard; either way every shard pays the fixed cost
            Items items = durations.items().get(taskPath);
            double[] shardWork = items != null && items.by() == split.by() ? shardWork(items, work, split.count()) : null;
            for (int shard = 0; shard < split.count(); shard++) {
                double seconds = (shardWork != null ? shardWork[shard] : work / split.count()) + overhead;
                double load = seconds * leaseRatio;
                double chain = chain(taskPath, seconds, load, taskForks, durations);
                double[] layers = new double[layerCount];
                addLayers(layers, taskForks, chain);
                units.add(
                    new Unit(CiPartAssignment.shardKey(taskPath, shard), project, taskPath, shard, load, chain, heavy ? load : 0, layers)
                );
            }
            // the project still has a home part, even when all of its work is split
            projectSeconds.putIfAbsent(project, 0.0);
        }
        projectSeconds.forEach(
            (project, seconds) -> units.add(
                new Unit(
                    project,
                    project,
                    null,
                    -1,
                    seconds,
                    longestTest.getOrDefault(project, 0.0),
                    heavySeconds.getOrDefault(project, 0.0),
                    projectLayers.getOrDefault(project, new double[layerCount])
                )
            )
        );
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
     * How long a test task (or shard) takes from start to end: its measured duration, or with planner-sized forks and a
     * measured lease time, its lease time spread over those forks plus its fixed cost, since its measured duration was
     * taken with however many forks it had then. With one fork it takes at least its measured duration: that run was
     * serial too, or had more forks.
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

    private static int bestPart(Unit unit, Parts parts, Set<Integer> taken) {
        int best = -1;
        double bestFinish = Double.MAX_VALUE;
        for (int part = 0; part < parts.count(); part++) {
            if (taken.contains(part) && taken.size() < parts.count()) {
                continue;
            }
            double finish = parts.finishWith(unit, part);
            if (best < 0 || finish < bestFinish - 1e-9 || (Math.abs(finish - bestFinish) <= 1e-9 && parts.load[part] < parts.load[best])) {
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
