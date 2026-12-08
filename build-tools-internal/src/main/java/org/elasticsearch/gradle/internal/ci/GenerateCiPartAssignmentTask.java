/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.gradle.api.DefaultTask;
import org.gradle.api.file.RegularFileProperty;
import org.gradle.api.provider.SetProperty;
import org.gradle.api.tasks.Input;
import org.gradle.api.tasks.InputFile;
import org.gradle.api.tasks.Optional;
import org.gradle.api.tasks.OutputFile;
import org.gradle.api.tasks.PathSensitive;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.TaskAction;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Regenerates the checked-in CI part assignment from the planner config and the duration snapshot. The
 * output is source-controlled, so the task is deliberately not cacheable.
 */
public abstract class GenerateCiPartAssignmentTask extends DefaultTask {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @InputFile
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract RegularFileProperty getConfigFile();

    @InputFile
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract RegularFileProperty getDurationsFile();

    /**
     * Every project path of the build. Durations of other projects, which were removed or renamed after the durations were
     * exported, are left out, so the assignment only places projects that exist. Unset or empty means no filtering.
     */
    @Input
    @Optional
    public abstract SetProperty<String> getProjectPaths();

    @OutputFile
    public abstract RegularFileProperty getAssignmentFile();

    @TaskAction
    public void generate() throws IOException {
        CiPartPlanner.Config config = CiPartPlanner.parseConfig(Files.readString(getConfigFile().get().getAsFile().toPath()));
        String durationsJson = Files.readString(getDurationsFile().get().getAsFile().toPath());
        Set<String> projectPaths = getProjectPaths().getOrElse(Set.of());
        if (projectPaths.isEmpty() == false) {
            Set<String> gone = new TreeSet<>();
            durationsJson = withoutOtherProjects(durationsJson, projectPaths, gone);
            if (gone.isEmpty() == false) {
                getLogger().warn(
                    "Left out the durations of {} projects that are not in the build (removed or renamed): {}. Export the durations "
                        + "again to drop them from [{}] too.",
                    gone.size(),
                    gone,
                    getDurationsFile().get().getAsFile().getName()
                );
            }
        }
        CiPartPlanner.Durations durations = CiPartPlanner.parseDurations(durationsJson);
        CiPartAssignment assignment = CiPartPlanner.plan(config, durations);
        Files.writeString(getAssignmentFile().get().getAsFile().toPath(), assignment.toJson());
        double[] minutes = CiPartPlanner.estimatedMinutes(assignment, config, durations);
        for (int i = 0; i < minutes.length; i++) {
            getLogger().lifecycle(String.format(Locale.ROOT, "part %d: ~%.1f min of tests (planner model)", i + 1, minutes[i]));
        }
    }

    /**
     * {@code durationsJson} without the entries of projects that are not in {@code projectPaths}, adding those projects to
     * {@code gone}. The {@code projects} map is keyed by project path; every other map of the file by task path.
     */
    static String withoutOtherProjects(String durationsJson, Set<String> projectPaths, Set<String> gone) {
        try {
            JsonNode root = MAPPER.readTree(durationsJson);
            for (Iterator<Map.Entry<String, JsonNode>> fields = root.fields(); fields.hasNext();) {
                Map.Entry<String, JsonNode> field = fields.next();
                if (field.getValue() instanceof ObjectNode map) {
                    boolean byProject = field.getKey().equals("projects");
                    for (Iterator<String> keys = map.fieldNames(); keys.hasNext();) {
                        String key = keys.next();
                        String project = byProject ? key : projectOf(key);
                        if (projectPaths.contains(project) == false) {
                            gone.add(project);
                            keys.remove();
                        }
                    }
                }
            }
            return MAPPER.writeValueAsString(root);
        } catch (IOException e) {
            throw new UncheckedIOException("Invalid durations", e);
        }
    }

    private static String projectOf(String taskPath) {
        int i = taskPath.lastIndexOf(':');
        return i <= 0 ? ":" : taskPath.substring(0, i);
    }
}
