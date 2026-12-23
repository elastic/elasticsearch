/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import org.gradle.api.GradleException;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.artifacts.ArtifactCollection;
import org.gradle.api.artifacts.Configuration;
import org.gradle.api.artifacts.type.ArtifactTypeDefinition;
import org.gradle.api.attributes.Category;
import org.gradle.api.attributes.Usage;

import java.util.List;
import java.util.Map;

/**
 * Registers {@code generateDependenciesReport}, which concatenates the {@code dependenciesInfo} CSV files of all
 * projects applying {@link DependenciesInfoPlugin} into one third party dependencies report.
 *
 * <p>The applying project depends on every other project (paths come from {@link ProjectDirectoriesService}, so no other
 * project is walked or configured) and resolves the {@code dependencyInfos} configuration through a lenient artifact
 * view. Projects that expose no dependency info variant drop out of the view; any other resolution failure fails the
 * task instead of silently removing a project's rows from the report.
 */
public class DependenciesReportPlugin implements Plugin<Project> {

    public static final String DEPENDENCY_INFOS_CONFIGURATION = "dependencyInfos";
    public static final String TASK_NAME = "generateDependenciesReport";

    @Override
    public void apply(Project project) {
        Configuration dependencyInfos = project.getConfigurations().create(DEPENDENCY_INFOS_CONFIGURATION, config -> {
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
        ArtifactCollection artifacts = dependencyInfos.getIncoming().artifactView(view -> {
            view.setLenient(true);
            view.attributes(a -> a.attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, "csv"));
        }).getArtifacts();

        project.getTasks().register(TASK_NAME, ConcatFilesTask.class, task -> {
            task.setFiles(artifacts.getArtifactFiles());
            task.setHeaderLine("name,version,url,license,sourceURL");
            task.doFirst(t -> {
                List<Throwable> unexpected = artifacts.getFailures().stream().filter(f -> isExpectedSkip(messageOf(f)) == false).toList();
                if (unexpected.isEmpty() == false) {
                    throw new GradleException(
                        "Failed to resolve dependency info files: " + unexpected.stream().map(DependenciesReportPlugin::messageOf).toList()
                    );
                }
            });
        });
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
