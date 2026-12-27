/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import com.google.common.collect.Iterables;

import org.gradle.api.DefaultTask;
import org.gradle.api.GradleException;
import org.gradle.api.artifacts.ArtifactCollection;
import org.gradle.api.file.ConfigurableFileCollection;
import org.gradle.api.file.RegularFileProperty;
import org.gradle.api.provider.ListProperty;
import org.gradle.api.provider.Property;
import org.gradle.api.tasks.Input;
import org.gradle.api.tasks.InputFiles;
import org.gradle.api.tasks.Internal;
import org.gradle.api.tasks.OutputFile;
import org.gradle.api.tasks.TaskAction;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Concatenates the dependency info CSV files into the third party dependencies report, removing duplicate lines.
 *
 * <p>The artifacts come from a lenient view, so projects without dependency info drop out. Any other resolution
 * failure fails the task instead of silently removing a project's rows from the report.
 */
public abstract class DependenciesReportTask extends DefaultTask {

    /** The CSV files to concatenate. */
    @InputFiles
    public abstract ConfigurableFileCollection getFiles();

    /** The lenient artifact collection whose failures are checked before concatenating. */
    @Internal
    public abstract Property<ArtifactCollection> getDependencyInfoArtifacts();

    /** Line added at the top of the report. */
    @Input
    public abstract Property<String> getHeaderLine();

    /** Lines appended after the concatenated files. */
    @Input
    public abstract ListProperty<String> getAdditionalLines();

    @OutputFile
    public abstract RegularFileProperty getTarget();

    @TaskAction
    public void generate() throws IOException {
        List<String> unexpected = getDependencyInfoArtifacts().get()
            .getFailures()
            .stream()
            .map(DependenciesReportTask::messageOf)
            .filter(message -> isExpectedSkip(message) == false)
            .toList();
        if (unexpected.isEmpty() == false) {
            throw new GradleException("Failed to resolve dependency info files: " + unexpected);
        }

        File target = getTarget().get().getAsFile();
        target.getParentFile().mkdirs();
        Files.writeString(target.toPath(), getHeaderLine().get() + '\n');

        Set<String> uniqueLines = new LinkedHashSet<>();
        for (File f : getFiles()) {
            if (f.exists()) {
                uniqueLines.addAll(Files.readAllLines(f.toPath(), StandardCharsets.UTF_8));
            }
        }
        Files.write(
            target.toPath(),
            Iterables.concat(uniqueLines, getAdditionalLines().get()),
            StandardCharsets.UTF_8,
            StandardOpenOption.APPEND
        );
        if (Files.readAllLines(target.toPath()).size() < 100) {
            throw new GradleException("Suspiciously low number of dependencies. Double check.");
        }
    }

    private static String messageOf(Throwable failure) {
        Throwable source = failure.getCause() != null ? failure.getCause() : failure;
        return String.valueOf(source.getMessage());
    }

    /**
     * Whether a resolution failure only says that a project has no dependency info: no matching variant, only variants
     * that say nothing about the requested attributes (e.g. test cluster variants, which makes the selection ambiguous),
     * or artifacts of another type (e.g. directory artifacts of the archive projects). A failure that mentions the
     * {@code dependenciesInfoFiles} variant is never expected.
     */
    static boolean isExpectedSkip(String message) {
        boolean noDependencyInfo = message.contains("No matching variant")
            || message.contains("cannot choose between")
            || message.contains("several available matching variants")
            || message.contains("match the consumer attributes");
        return noDependencyInfo && message.contains("dependenciesInfoFiles") == false;
    }
}
