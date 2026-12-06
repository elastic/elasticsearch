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
 * as long as its longest chain of work that cannot run in parallel. Without the configuration cache Gradle runs the
 * tasks of one project one at a time, so a project is one such chain; with it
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
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Config(
        @JsonProperty("parts") int parts,
        @JsonProperty("workers") int workers,
        @JsonProperty("parallelProjectTasks") boolean parallelProjectTasks
    ) {
        public Config {
            if (parts < 1 || workers < 1) {
                throw new IllegalArgumentException("parts and workers must be positive");
            }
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
     */
    private record Unit(String project, double seconds, double chain) {}

    /** The model's state of every part while projects are placed. */
    private static final class Parts {
        private final double[] load;
        private final double[] chain;
        private final int workers;

        Parts(Config config) {
            load = new double[config.parts()];
            chain = new double[config.parts()];
            workers = config.workers();
        }

        int count() {
            return load.length;
        }

        double finish(int part) {
            return Math.max(load[part] / workers, chain[part]);
        }

        /** The finish time of {@code part} if {@code unit} were placed on it. */
        double finishWith(Unit unit, int part) {
            return Math.max((load[part] + unit.seconds()) / workers, Math.max(chain[part], unit.chain()));
        }

        void place(Unit unit, int part) {
            load[part] += unit.seconds();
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
        return new CiPartAssignment(config.parts(), projects);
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
        Map<String, Double> seconds = new TreeMap<>(durations.projects());
        Map<String, Double> longestTest = new TreeMap<>();
        for (Map.Entry<String, Double> e : durations.tests().entrySet()) {
            String project = projectOf(e.getKey());
            seconds.merge(project, e.getValue(), Double::sum);
            longestTest.merge(project, e.getValue(), Math::max);
        }
        List<Unit> units = new ArrayList<>();
        seconds.forEach((project, total) -> {
            double chain = config.parallelProjectTasks() ? longestTest.getOrDefault(project, 0.0) : total;
            units.add(new Unit(project, total, chain));
        });
        return units;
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
