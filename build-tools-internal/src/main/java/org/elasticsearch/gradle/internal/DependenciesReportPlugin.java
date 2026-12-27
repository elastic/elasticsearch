/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import org.elasticsearch.gradle.VersionProperties;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.artifacts.type.ArtifactTypeDefinition;
import org.gradle.api.attributes.Category;
import org.gradle.api.attributes.Usage;

import java.io.File;
import java.util.List;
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
            // the -Dcsv system property overrides the report location; a relative path is resolved against the working directory
            // of the invocation, as before, not against the project directory
            task.getTarget()
                .convention(
                    project.getLayout()
                        .file(
                            project.getProviders()
                                .systemProperty("csv")
                                .orElse(
                                    project.getLayout()
                                        .getBuildDirectory()
                                        .file("reports/dependencies/es-dependencies.csv")
                                        .map(f -> f.getAsFile().getPath())
                                )
                                .map(path -> new File(path).getAbsoluteFile())
                        )
                );
            task.getAdditionalLines().add(openJdkLine());
            task.getAdditionalLines().add(String.join(",", RHEL_UBI_FIELDS));
        });
    }

    /** Explicit dependency on the bundled JDK, which is not a resolved dependency of any project. */
    private static String openJdkLine() {
        String jdkVersion = VersionProperties.getVersions().get("bundled_jdk").split("@")[0];
        String jdkMajorVersion = jdkVersion.split("[+.]")[0];
        String sourceUrl = "https://github.com/openjdk/jdk" + jdkMajorVersion + "u/archive/refs/tags/jdk-" + jdkVersion + ".tar.gz";
        return "OpenJDK," + jdkVersion + ",https://openjdk.java.net/,GPL-2.0-with-classpath-exception," + sourceUrl;
    }

    /** Explicit dependency on the RHEL UBI Docker base image. */
    private static final List<String> RHEL_UBI_FIELDS = List.of(
        "Red Hat Universal Base Image minimal",
        "9",
        "https://catalog.redhat.com/software/containers/ubi9-minimal/61832888c0d15aff4912fe0d",
        "Custom;https://www.redhat.com/licenses/EULA_Red_Hat_Universal_Base_Image_English_20190422.pdf",
        "https://oss-dependencies.elastic.co/red-hat-universal-base-image-minimal/9/ubi-minimal-9-source.tar.gz"
    );
}
