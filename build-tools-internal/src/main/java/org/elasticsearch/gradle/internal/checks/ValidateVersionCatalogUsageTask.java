/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.checks;

import org.gradle.api.DefaultTask;
import org.gradle.api.GradleException;
import org.gradle.api.file.ConfigurableFileCollection;
import org.gradle.api.file.ProjectLayout;
import org.gradle.api.file.RegularFileProperty;
import org.gradle.api.tasks.CacheableTask;
import org.gradle.api.tasks.InputFile;
import org.gradle.api.tasks.InputFiles;
import org.gradle.api.tasks.OutputFile;
import org.gradle.api.tasks.PathSensitive;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.TaskAction;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.inject.Inject;

/**
 * Fails when a Gradle script declares a dependency with a literal version on a group that is managed in the
 * {@code gradle/libs.versions.toml} version catalog. Such dependencies must use the catalog accessor instead, so that
 * the catalog stays the single place where Renovate (and humans) update the version.
 *
 * <p>The check is line based: it detects quoted {@code group:artifact:version[:classifier]} strings and single-line map notation
 * ({@code group: 'x', name: 'y', version: 'z'}). Multi-line map notation is not detected.
 */
@CacheableTask
public abstract class ValidateVersionCatalogUsageTask extends DefaultTask {

    private static final Pattern CATALOG_MODULE = Pattern.compile("\"([\\w.-]+):[\\w.-]+(?::[^\"]*)?\"");
    private static final Pattern CATALOG_GROUP = Pattern.compile("\\bgroup\\s*=\\s*\"([\\w.-]+)\"");
    // a quoted "group:artifact:version[:classifier]" coordinate (the version may be a literal or an interpolated ${...} expression)
    private static final Pattern VERSIONED_COORDINATE = Pattern.compile("[\"']([\\w.-]+):[\\w.-]+:[^\"':]+(?::[^\"':]+)?[\"']");
    // map notation on a single line, e.g. group: "io.netty", name: "netty-buffer", version: "4.1.1.Final"
    private static final Pattern VERSIONED_MAP_NOTATION = Pattern.compile("\\bgroup\\s*:\\s*[\"']([\\w.-]+)[\"'].*\\bversion\\s*:");

    private final ProjectLayout layout;

    @Inject
    public ValidateVersionCatalogUsageTask(ProjectLayout layout) {
        this.layout = layout;
    }

    /** The version catalog defining the managed groups. */
    @InputFile
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract RegularFileProperty getCatalogFile();

    /** The scripts to validate. */
    @InputFiles
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract ConfigurableFileCollection getScriptFiles();

    @OutputFile
    public abstract RegularFileProperty getMarkerFile();

    @TaskAction
    public void validate() throws IOException {
        Set<String> groups = catalogGroups(Files.readAllLines(getCatalogFile().get().getAsFile().toPath(), StandardCharsets.UTF_8));
        File root = layout.getSettingsDirectory().getAsFile();
        List<String> violations = new ArrayList<>();
        for (File script : getScriptFiles()) {
            String relativePath = root.toPath().relativize(script.toPath()).toString();
            violations.addAll(findViolations(relativePath, Files.readAllLines(script.toPath(), StandardCharsets.UTF_8), groups));
        }
        if (violations.isEmpty() == false) {
            throw new GradleException(
                "Dependencies on groups managed in gradle/libs.versions.toml must use the catalog accessor (e.g. libs.netty.buffer) "
                    + "instead of a versioned coordinate:\n  "
                    + String.join("\n  ", violations)
            );
        }
        Files.writeString(getMarkerFile().get().getAsFile().toPath(), "ok", StandardCharsets.UTF_8);
    }

    /** Returns the groups of all libraries declared in the {@code [libraries]} section of the catalog. */
    static Set<String> catalogGroups(List<String> catalogLines) {
        Set<String> groups = new TreeSet<>();
        boolean inLibraries = false;
        for (String line : catalogLines) {
            String trimmed = line.trim();
            if (trimmed.startsWith("[")) {
                inLibraries = trimmed.equals("[libraries]");
            } else if (inLibraries && trimmed.startsWith("#") == false) {
                Matcher group = CATALOG_GROUP.matcher(trimmed);
                Matcher module = CATALOG_MODULE.matcher(trimmed);
                if (group.find()) {
                    groups.add(group.group(1));
                } else if (module.find()) {
                    groups.add(module.group(1));
                }
            }
        }
        return groups;
    }

    /** Returns one message per versioned coordinate on a managed group found in {@code lines}. */
    static List<String> findViolations(String file, List<String> lines, Set<String> groups) {
        List<String> violations = new ArrayList<>();
        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i).trim();
            if (line.startsWith("//") || line.startsWith("*")) {
                continue;
            }
            Matcher matcher = VERSIONED_COORDINATE.matcher(line);
            while (matcher.find()) {
                if (groups.contains(matcher.group(1))) {
                    violations.add(file + ":" + (i + 1) + ": " + matcher.group());
                }
            }
            Matcher mapNotation = VERSIONED_MAP_NOTATION.matcher(line);
            if (mapNotation.find() && groups.contains(mapNotation.group(1))) {
                violations.add(file + ":" + (i + 1) + ": " + line);
            }
        }
        return violations;
    }
}
