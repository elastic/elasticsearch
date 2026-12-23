/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import org.gradle.api.Plugin;
import org.gradle.api.initialization.ProjectDescriptor;
import org.gradle.api.initialization.Settings;

import java.io.File;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Registers a {@link ProjectDirectoriesService} seeded from the settings project descriptor tree, so aggregator
 * projects can enumerate other projects by path without touching live {@code Project} instances.
 */
public class ProjectDirectoriesSettingsPlugin implements Plugin<Settings> {

    @Override
    public void apply(Settings settings) {
        settings.getGradle().settingsEvaluated(ignored -> {
            Map<String, File> projectDirs = collectProjectDirs(settings.getRootProject());
            settings.getGradle()
                .getSharedServices()
                .registerIfAbsent(ProjectDirectoriesService.NAME, ProjectDirectoriesService.class, spec -> {
                    spec.getParameters().getProjectDirs().set(projectDirs);
                });
        });
    }

    static Map<String, File> collectProjectDirs(ProjectDescriptor root) {
        Map<String, File> projectDirs = new LinkedHashMap<>();
        collect(root, projectDirs);
        return projectDirs;
    }

    private static void collect(ProjectDescriptor project, Map<String, File> projectDirs) {
        projectDirs.put(project.getPath(), project.getProjectDir().toPath().normalize().toFile());
        for (ProjectDescriptor child : project.getChildren()) {
            collect(child, projectDirs);
        }
    }
}
