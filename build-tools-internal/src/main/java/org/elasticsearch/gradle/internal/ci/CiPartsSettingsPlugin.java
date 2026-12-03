/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.file.Directory;
import org.gradle.api.initialization.ProjectDescriptor;
import org.gradle.api.initialization.Settings;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Declares the suites of CI part tasks once, in {@code settings.gradle}, and derives everything Gradle needs from them:
 * <pre>
 * ciParts {
 *   suites {
 *     check {
 *       partTaskPrefix = 'checkPart'
 *       rootTask = 'check'
 *       directory = '.ci/test-parts'
 *     }
 *   }
 * }
 * </pre>
 * Every project with lifecycle tasks gets {@link CiPartsPlugin}, which registers the part tasks of each suite, and the root
 * project gets a {@link GenerateCiPartAssignmentTask} per suite. A new suite is therefore one declaration plus its
 * directory (and an entry in {@code .buildkite/scripts/ci-parts/suites.ts}, which exports its durations).
 *
 * <p>The declared suites are kept as immutable {@link CiPartSuite}s in {@link CiPartSuitesService}, a build service, and
 * the plugins are applied from a {@code gradle.lifecycle.beforeProject} action, so no project reads the settings or
 * another project's state, as Isolated Projects and the configuration cache require.
 */
public abstract class CiPartsSettingsPlugin implements Plugin<Settings> {

    @Override
    public void apply(Settings settings) {
        CiPartsSettingsExtension extension = settings.getExtensions().create("ciParts", CiPartsSettingsExtension.class);
        // the suites and projects are only known once the settings script has run
        settings.getGradle().settingsEvaluated(s -> {
            List<CiPartSuite> suites = extension.getSuites().stream().map(CiPartSuiteSpec::toSuite).toList();
            Set<String> projectPaths = Set.copyOf(projectPaths(s.getRootProject(), new TreeSet<>()));
            CiPartSuitesService.register(s.getGradle(), suites);
            s.getGradle().getLifecycle().beforeProject(project -> configureProject(project, projectPaths));
        });
    }

    /**
     * Applies {@code elasticsearch.ci-parts} to {@code project} if it has lifecycle tasks, and registers the generate task of
     * each suite of {@link CiPartSuitesService} in the root project. {@code projectPaths} are those of every project of the
     * build, which the generate tasks keep the durations of.
     */
    static void configureProject(Project project, Set<String> projectPaths) {
        project.getPluginManager().withPlugin("lifecycle-base", p -> project.getPluginManager().apply("elasticsearch.ci-parts"));
        if (project.getPath().equals(Project.PATH_SEPARATOR)) {
            for (CiPartSuite suite : CiPartSuitesService.suitesOf(project.getGradle())) {
                registerGenerateTask(project, suite, projectPaths);
            }
        }
    }

    private static void registerGenerateTask(Project rootProject, CiPartSuite suite, Set<String> projectPaths) {
        rootProject.getTasks().register(suite.generateTaskName(), GenerateCiPartAssignmentTask.class, t -> {
            t.setGroup("build");
            t.setDescription("Regenerates " + suite.assignmentFile() + " from config.json and durations.json.");
            Directory buildRoot = rootProject.getLayout().getSettingsDirectory();
            t.getConfigFile().set(buildRoot.file(suite.configFile()));
            t.getDurationsFile().set(buildRoot.file(suite.durationsFile()));
            t.getAssignmentFile().set(buildRoot.file(suite.assignmentFile()));
            t.getProjectPaths().set(projectPaths);
        });
    }

    private static Set<String> projectPaths(ProjectDescriptor project, Set<String> paths) {
        paths.add(project.getPath());
        for (ProjectDescriptor child : project.getChildren()) {
            projectPaths(child, paths);
        }
        return paths;
    }
}
