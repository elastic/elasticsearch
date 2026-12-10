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
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Config(
        @JsonProperty("parts") int parts,
        @JsonProperty("workers") int workers,
        @JsonProperty("parallelProjectTasks") boolean parallelProjectTasks,
        @JsonProperty("heavyTestLimit") int heavyTestLimit,
        @JsonProperty("roots") Map<String, List<String>> roots,
        @JsonProperty("placeWithoutDurations") List<String> placeWithoutDurations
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
        }

        public Config(int parts, int workers, boolean parallelProjectTasks, int heavyTestLimit, Map<String, List<String>> roots) {
            this(parts, workers, parallelProjectTasks, heavyTestLimit, roots, List.of());
        }

        public Config(int parts, int workers, boolean parallelProjectTasks, int heavyTestLimit) {
            this(parts, workers, parallelProjectTasks, heavyTestLimit, Map.of());
        }

        public Config(int parts, int workers, boolean parallelProjectTasks) {
            this(parts, workers, parallelProjectTasks, 0);
        }
    }

    /**
     * Median executed durations in seconds ({@code .ci/test-parts/durations.json}), exported from CI by
     * {@code .buildkite/scripts/ci-parts/export.ts}.
     *
     * @param tests    test task path to its duration
     * @param projects project path to the summed duration of its non-test tasks, without the ones its tests depend on
     *                 (compilation, jars)
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Durations(@JsonProperty("tests") Map<String, Double> tests, @JsonProperty("projects") Map<String, Double> projects) {
        public Durations {
            tests = tests == null ? Map.of() : tests;
            projects = projects == null ? Map.of() : projects;
        }
    }

    /**
     * One project's work.
     *
     * @param seconds all of its work
     * @param chain   the part of it that runs one task after another
     * @param heavy   the part of it in test tasks that start clusters
     */
    private record Unit(String project, double seconds, double chain, double heavy) {}

    /** The model's state of every part while projects are placed. */
    private static final class Parts {
        private final double[] load;
        private final double[] heavyLoad;
        private final double[] chain;
        private final int workers;
        private final int heavyTestLimit;

        Parts(Config config) {
            load = new double[config.parts()];
            heavyLoad = new double[config.parts()];
            chain = new double[config.parts()];
            workers = config.workers();
            heavyTestLimit = config.heavyTestLimit();
        }

        int count() {
            return load.length;
        }

        double finish(int part) {
            return finish(load[part], heavyLoad[part], chain[part]);
        }

        /** The finish time of {@code part} if {@code unit} were placed on it. */
        double finishWith(Unit unit, int part) {
            return finish(load[part] + unit.seconds(), heavyLoad[part] + unit.heavy(), Math.max(chain[part], unit.chain()));
        }

        private double finish(double partLoad, double partHeavyLoad, double longestChain) {
            double finish = Math.max(partLoad / workers, longestChain);
            return heavyTestLimit > 0 ? Math.max(finish, partHeavyLoad / heavyTestLimit) : finish;
        }

        void place(Unit unit, int part) {
            load[part] += unit.seconds();
            heavyLoad[part] += unit.heavy();
            chain[part] = Math.max(chain[part], unit.chain());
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
        Parts parts = new Parts(config);
        Map<String, Integer> projects = new TreeMap<>();
        List<Unit> units = new ArrayList<>(units(config, durations));
        units.sort(Comparator.comparingDouble(Unit::seconds).reversed().thenComparing(Unit::project));
        for (Unit unit : units) {
            int part = bestPart(unit, parts);
            parts.place(unit, part);
            projects.put(unit.project(), part + 1);
        }
        return new CiPartAssignment(config.parts(), projects, config.roots());
    }

    /**
     * Estimated duration in minutes of each part under the planner's model (index 0 is part 1). Useful to
     * review a generated assignment; it ignores fixed per-job overhead such as checkout and compilation.
     */
    public static double[] estimatedMinutes(CiPartAssignment assignment, Config config, Durations durations) {
        Parts parts = new Parts(config);
        for (Unit unit : units(config, durations)) {
            parts.place(unit, assignment.homePart(unit.project()) - 1);
        }
        double[] minutes = new double[parts.count()];
        for (int i = 0; i < minutes.length; i++) {
            minutes[i] = parts.finish(i) / 60;
        }
        return minutes;
    }

    private static List<Unit> units(Config config, Durations durations) {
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
        for (Map.Entry<String, Double> e : durations.tests().entrySet()) {
            String taskPath = e.getKey();
            String project = projectOf(taskPath);
            if (inSuite(config, project) == false) {
                continue;
            }
            boolean heavy = CiHeavyTestThrottle.isHeavy(taskPath.substring(taskPath.lastIndexOf(':') + 1));
            seconds.merge(project, e.getValue(), Double::sum);
            longestTest.merge(project, e.getValue(), Math::max);
            heavySeconds.merge(project, heavy ? e.getValue() : 0.0, Double::sum);
        }
        List<Unit> units = new ArrayList<>();
        seconds.forEach((project, total) -> {
            double chain = config.parallelProjectTasks() ? longestTest.getOrDefault(project, 0.0) : total;
            units.add(new Unit(project, total, chain, heavySeconds.getOrDefault(project, 0.0)));
        });
        return units;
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
