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
import org.gradle.api.Project;
import org.gradle.api.artifacts.ArtifactCollection;
import org.gradle.api.artifacts.Configuration;
import org.gradle.api.artifacts.type.ArtifactTypeDefinition;
import org.gradle.api.attributes.Category;
import org.gradle.api.attributes.Usage;

import java.util.Map;

/**
 * Registers {@code generateDependenciesReport}, which concatenates the {@code dependenciesInfo} CSV files of all
 * projects applying {@link DependenciesInfoPlugin} into one third party dependencies report.
 *
 * <p>The applying project depends on every other project (paths come from {@link ProjectDirectoriesService}, so no other
 * project is walked or configured) and resolves the {@code dependencyInfos} configuration through a lenient artifact
 * view. Projects that expose no dependency info variant drop out of the view; any other resolution failure fails the
 * task (see {@link DependenciesReportTask}).
 */
public class DependenciesReportPlugin implements Plugin<Project> {

    public static final String DEPENDENCY_INFOS_CONFIGURATION = "dependencyInfos";
    public static final String TASK_NAME = "generateDependenciesReport";

    @Override
    public void apply(Project project) {
        var dependencyInfos = project.getConfigurations().create(DEPENDENCY_INFOS_CONFIGURATION, config -> {
            config.attributes(attributes -> {
                attributes.attribute(Category.CATEGORY_ATTRIBUTE, project.getObjects().named(Category.class, Category.DOCUMENTATION));
                attributes.attribute(
                    Usage.USAGE_ATTRIBUTE,
                    project.getObjects().named(Usage.class, DependenciesInfoPlugin.USAGE_ATTRIBUTE)
                );
            });
        });

        for (String projectPath : ProjectDirectoriesService.of(project).getProjectPaths()) {
            if (projectPath.equals(Project.PATH_SEPARATOR) == false && projectPath.equals(project.getPath()) == false) {
                project.getDependencies()
                    .add(DEPENDENCY_INFOS_CONFIGURATION, project.getDependencies().project(Map.of("path", projectPath)));
            }
        }

        // only csv artifacts: some projects expose directories under compatible attributes
        var artifacts = dependencyInfos.getIncoming().artifactView(view -> {
            view.setLenient(true);
            view.attributes(a -> a.attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, "csv"));
        }).getArtifacts();

        project.getTasks().register(TASK_NAME, DependenciesReportTask.class, task -> {
            task.getFiles().from(artifacts.getArtifactFiles());
            task.getDependencyInfoArtifacts().set(artifacts);
            task.getHeaderLine().set("name,version,url,license,sourceURL");
        });
    }
}
