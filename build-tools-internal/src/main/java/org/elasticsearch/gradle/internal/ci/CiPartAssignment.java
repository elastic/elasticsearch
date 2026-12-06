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
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Which CI part ({@code checkPart1..N}) runs each project's {@code check}, and which part runs each shard of the test
 * tasks that are split.
 *
 * <p>The assignment is generated from historical durations by {@link CiPartPlanner} and checked in, so
 * the placement of every project is reviewable and reproducible. A project or shard it does not list (a new one)
 * falls back to a stable hash of its path, so the assignment never has to be regenerated for the build
 * to stay correct - only to stay balanced.
 *
 * <p>A split test task still belongs to its project's {@code check}, so it is in the home part's task graph too; the
 * build runs in each part only the shards that part holds, possibly none (see {@link CiPartsPlugin}).
 *
 * @param parts    the number of CI parts; part numbers are {@code 1..parts}
 * @param projects project path to the part that runs its {@code check}
 * @param splits   test tasks that run as several shards, keyed by task path
 * @param shards   {@code <task path>#<shard>} of a split test task to the part that runs that shard
 * @param roots    for a suite whose projects do not all share one root task, the projects in the suite, each with the
 *                 names of the tasks its home part runs; copied from the planner config
 * @param forks    test tasks that start clusters to the test JVMs each runs at once in CI parts, sized by the planner to
 *                 the task's work; see {@link CiHeavyTestThrottle}
 * @param forkBudget how many test tasks that start clusters may run at once with at least 1, 2, 3... forks: the
 *                 capacity of each layer of {@link CiHeavyTestThrottle}'s fork budget, whose sum bounds the forks such
 *                 tasks hold at once; copied from the planner config. Empty leaves those tasks' forks alone and limits
 *                 them by count only
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonPropertyOrder({ "comment", "parts", "projects", "splits", "shards", "roots", "forkBudget", "forks" })
public record CiPartAssignment(
    @JsonProperty("parts") int parts,
    @JsonProperty("projects") Map<String, Integer> projects,
    @JsonProperty("splits") Map<String, Split> splits,
    @JsonProperty("shards") Map<String, Integer> shards,
    @JsonProperty("roots") @JsonInclude(JsonInclude.Include.NON_EMPTY) Map<String, List<String>> roots,
    @JsonProperty("forks") @JsonInclude(JsonInclude.Include.NON_EMPTY) Map<String, Integer> forks,
    @JsonProperty("forkBudget") @JsonInclude(JsonInclude.Include.NON_EMPTY) List<Integer> forkBudget
) {

    static final String COMMENT =
        "Generated from config.json and durations.json in this directory, see .ci/test-parts/README.md. Do not edit.";

    private static final ObjectMapper MAPPER = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT)
        .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);

    /**
     * How a test task is split into shards.
     *
     * @param count the number of shards
     * @param by    what is distributed across shards
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record Split(@JsonProperty("count") int count, @JsonProperty("by") SplitBy by) {
        public Split {
            if (count < 2) {
                throw new IllegalArgumentException("a split needs at least 2 shards but was " + count);
            }
            if (by == null) {
                throw new IllegalArgumentException("a split needs a 'by' mode");
            }
        }
    }

    /** What a split test task distributes across its shards. */
    public enum SplitBy {
        /** Top-level test classes: for tasks with many classes. */
        @JsonProperty("class")
        CLASS,
        /** YAML test files of a single {@code ESClientYamlSuiteTestCase} class. */
        @JsonProperty("yamlFile")
        YAML_FILE
    }

    public CiPartAssignment {
        if (parts < 1) {
            throw new IllegalArgumentException("parts must be positive but was " + parts);
        }
        projects = new TreeMap<>(projects == null ? Map.of() : projects);
        splits = new TreeMap<>(splits == null ? Map.of() : splits);
        shards = new TreeMap<>(shards == null ? Map.of() : shards);
        roots = new TreeMap<>(roots == null ? Map.of() : roots);
        forks = new TreeMap<>(forks == null ? Map.of() : forks);
        forkBudget = List.copyOf(forkBudget == null ? List.of() : forkBudget);
        for (Integer capacity : forkBudget) {
            if (capacity == null || capacity < 1) {
                throw new IllegalArgumentException("every layer of the fork budget needs a positive capacity but was " + forkBudget);
            }
        }
        if (forks.isEmpty() == false && forkBudget.isEmpty()) {
            throw new IllegalArgumentException("forks need a fork budget");
        }
        for (Map.Entry<String, Integer> e : forks.entrySet()) {
            if (e.getValue() == null || e.getValue() < 1 || e.getValue() > forkBudget.size()) {
                throw new IllegalArgumentException(
                    "[" + e.getKey() + "] has " + e.getValue() + " forks; the fork budget allows 1 to " + forkBudget.size()
                );
            }
        }
        for (Map<String, Integer> m : List.of(projects, shards)) {
            for (Map.Entry<String, Integer> e : m.entrySet()) {
                if (e.getValue() == null || e.getValue() < 1 || e.getValue() > parts) {
                    throw new IllegalArgumentException("[" + e.getKey() + "] is assigned to part " + e.getValue() + " of " + parts);
                }
            }
        }
    }

    public CiPartAssignment(int parts, Map<String, Integer> projects) {
        this(parts, projects, Map.of(), Map.of());
    }

    public CiPartAssignment(int parts, Map<String, Integer> projects, Map<String, Split> splits, Map<String, Integer> shards) {
        this(parts, projects, splits, shards, Map.of());
    }

    public CiPartAssignment(
        int parts,
        Map<String, Integer> projects,
        Map<String, Split> splits,
        Map<String, Integer> shards,
        Map<String, List<String>> roots
    ) {
        this(parts, projects, splits, shards, roots, Map.of(), List.of());
    }

    /**
     * The test JVMs test task {@code taskKey} (an assignment key) runs at once in CI parts. A task that starts clusters
     * and that the assignment does not size (a new one) gets one, the least weight in the fork budget. Only meaningful
     * with a {@link #forkBudget()}.
     */
    public int forksOf(String taskKey) {
        return forks.getOrDefault(taskKey, 1);
    }

    /**
     * The tasks the home part of {@code projectPath} runs: those listed in {@link #roots()} when the suite lists its
     * projects there (none for a project it does not list), else {@code defaultRoot}.
     */
    public List<String> rootTasks(String projectPath, String defaultRoot) {
        if (roots.isEmpty()) {
            return defaultRoot == null ? List.of() : List.of(defaultRoot);
        }
        return roots.getOrDefault(projectPath, List.of());
    }

    @JsonProperty("comment")
    String comment() {
        return COMMENT;
    }

    /** The part running the {@code check} of {@code projectPath}, or a hash-based default for a project the assignment does not list. */
    public int homePart(String projectPath) {
        return projects.getOrDefault(projectPath, defaultPart(projectPath));
    }

    /** Whether the assignment places project {@code projectPath}, rather than leaving it to the hash-based default. */
    public boolean places(String projectPath) {
        return projects.containsKey(projectPath);
    }

    /** The split of {@code taskPath}, or {@code null} when it runs as a whole. */
    public Split split(String taskPath) {
        return splits.get(taskPath);
    }

    /** The part running shard {@code shard} of split test task {@code taskPath}. */
    public int partOfShard(String taskPath, int shard) {
        String key = shardKey(taskPath, shard);
        return shards.getOrDefault(key, defaultPart(key));
    }

    /** The shards of split test task {@code taskPath} that run in any of {@code requestedParts}. */
    public Set<Integer> shardsInParts(String taskPath, Set<Integer> requestedParts) {
        Set<Integer> inParts = new TreeSet<>();
        Split split = split(taskPath);
        if (split != null) {
            for (int shard = 0; shard < split.count(); shard++) {
                if (requestedParts.contains(partOfShard(taskPath, shard))) {
                    inParts.add(shard);
                }
            }
        }
        return inParts;
    }

    static String shardKey(String taskPath, int shard) {
        return taskPath + "#" + shard;
    }

    int defaultPart(String key) {
        return 1 + CiShards.bucket(key, parts);
    }

    public static CiPartAssignment parse(String json) {
        try {
            return MAPPER.readValue(json, CiPartAssignment.class);
        } catch (IOException e) {
            throw new UncheckedIOException("Invalid CI part assignment", e);
        }
    }

    public String toJson() {
        try {
            return MAPPER.writeValueAsString(this) + "\n";
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
