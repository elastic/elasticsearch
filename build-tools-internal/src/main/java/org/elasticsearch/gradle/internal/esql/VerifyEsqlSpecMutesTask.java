/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.esql;

import org.gradle.api.DefaultTask;
import org.gradle.api.GradleException;
import org.gradle.api.file.DirectoryProperty;
import org.gradle.api.file.RegularFileProperty;
import org.gradle.api.provider.ListProperty;
import org.gradle.api.provider.Property;
import org.gradle.api.tasks.CacheableTask;
import org.gradle.api.tasks.Input;
import org.gradle.api.tasks.InputDirectory;
import org.gradle.api.tasks.InputFile;
import org.gradle.api.tasks.Optional;
import org.gradle.api.tasks.OutputFile;
import org.gradle.api.tasks.PathSensitive;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.TaskAction;
import org.yaml.snakeyaml.Yaml;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Fails when {@code muted-tests.yml} mutes a generated csv-spec class that is no longer generated. The generated
 * classes are named after a category, so moving a spec file to another category, or renaming a category, moves its
 * tests to another class. A mute on the old class then matches nothing and the test silently runs again; this task
 * makes that visible so the mute is moved along with the file.
 */
@CacheableTask
public abstract class VerifyEsqlSpecMutesTask extends DefaultTask {

    @InputFile
    @Optional
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract RegularFileProperty getMutedTestsFile();

    @InputDirectory
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract DirectoryProperty getGeneratedSourcesDir();

    @Input
    public abstract Property<String> getPackageName();

    @Input
    public abstract ListProperty<String> getVariantPrefixes();

    /** Marker so the task is up to date when neither the mutes nor the generated classes change. */
    @OutputFile
    public abstract RegularFileProperty getResultFile();

    @TaskAction
    public void verify() throws IOException {
        String packageName = getPackageName().get();
        File packageDir = new File(getGeneratedSourcesDir().getAsFile().get(), packageName.replace('.', '/'));
        TreeSet<String> stale = new TreeSet<>();
        if (getMutedTestsFile().isPresent()) {
            for (String className : mutedClasses(getMutedTestsFile().getAsFile().get())) {
                if (className.startsWith(packageName + ".") == false) {
                    continue;
                }
                String simpleName = className.substring(packageName.length() + 1);
                if (simpleName.contains(".") || isVariantClass(simpleName) == false) {
                    continue;
                }
                if (new File(packageDir, simpleName + ".java").exists() == false) {
                    stale.add(className);
                }
            }
        }
        if (stale.isEmpty() == false) {
            throw new GradleException(
                "muted-tests.yml mutes csv-spec classes that are not generated: "
                    + stale
                    + ". Generated classes are named <variant><PascalCategory>IT after the category of the spec file in"
                    + " spec_data.yml; move each mute to the class of the file's current category."
            );
        }
        Files.writeString(getResultFile().getAsFile().get().toPath(), "OK\n", StandardCharsets.UTF_8);
    }

    private boolean isVariantClass(String simpleName) {
        for (String prefix : getVariantPrefixes().get()) {
            if (simpleName.startsWith(prefix) && simpleName.endsWith("IT") && simpleName.length() > prefix.length() + 2) {
                return true;
            }
        }
        return false;
    }

    private static List<String> mutedClasses(File mutedTests) throws IOException {
        List<String> classes = new ArrayList<>();
        try (InputStream is = Files.newInputStream(mutedTests.toPath())) {
            Object root = new Yaml().load(is);
            if (root instanceof Map<?, ?> map && map.get("tests") instanceof List<?> tests) {
                for (Object test : tests) {
                    if (test instanceof Map<?, ?> entry && entry.get("class") instanceof String className) {
                        classes.add(className);
                    }
                }
            }
        }
        return classes;
    }
}
