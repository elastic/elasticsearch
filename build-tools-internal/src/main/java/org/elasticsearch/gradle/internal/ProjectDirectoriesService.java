/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import org.gradle.api.Project;
import org.gradle.api.provider.MapProperty;
import org.gradle.api.services.BuildService;
import org.gradle.api.services.BuildServiceParameters;

import java.io.File;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Shared build service holding a snapshot of project metadata (path, project directory and conventional build
 * directory) for every project.
 *
 * <p>Aggregator projects (distribution, docs, the root project) need to know which projects exist, for example
 * "all children of {@code :modules}", without walking live {@link Project} instances, which isolated projects
 * forbids. The snapshot is seeded from the settings project descriptor tree by {@link ProjectDirectoriesSettingsPlugin},
 * so aggregators can derive dependency declarations and file inputs from paths alone.
 *
 * <p>Builds that do not apply {@code elasticsearch.project-directories} (for example serverless TestKit builds)
 * must not call {@link #of(Project)}; optional consumers should look the service up by {@link #NAME} instead.
 */
public abstract class ProjectDirectoriesService implements BuildService<ProjectDirectoriesService.Params> {

    /** Shared-services registration name. */
    public static final String NAME = "elasticsearchProjectDirectories";

    private final Map<String, File> projectDirs;

    public ProjectDirectoriesService() {
        this.projectDirs = new TreeMap<>(getParameters().getProjectDirs().get());
    }

    /** Returns the service registered by {@link ProjectDirectoriesSettingsPlugin}. */
    public static ProjectDirectoriesService of(Project project) {
        var registration = project.getGradle().getSharedServices().getRegistrations().findByName(NAME);
        if (registration == null) {
            throw new IllegalStateException("Settings plugin 'elasticsearch.project-directories' is not applied");
        }
        return (ProjectDirectoriesService) registration.getService().get();
    }

    /** All project paths including the root path {@code :}, sorted. */
    public List<String> getProjectPaths() {
        return List.copyOf(projectDirs.keySet());
    }

    /**
     * Conventional {@code <projectDir>/build} directories keyed to project paths. Relocated build directories are not
     * known at settings time, so this only serves label lookups, e.g. naming the owner of a file under a build directory.
     */
    public Map<File, String> getProjectBuildDirs() {
        return buildDirs(projectDirs);
    }

    static Map<File, String> buildDirs(Map<String, File> projectDirs) {
        Map<File, String> buildDirs = new LinkedHashMap<>();
        projectDirs.forEach((path, dir) -> buildDirs.put(new File(dir, "build"), path));
        return buildDirs;
    }

    /** The project directory of the project with the given path. */
    public File getProjectDir(String projectPath) {
        File dir = projectDirs.get(projectPath);
        if (dir == null) {
            throw new IllegalArgumentException("Unknown project path [" + projectPath + "]");
        }
        return dir;
    }

    /** Sorted paths of the direct children of the given project path. */
    public List<String> getChildPaths(String parentPath) {
        return childPaths(projectDirs.keySet(), parentPath);
    }

    /** Sorted paths of all descendants of the given project path. */
    public List<String> getDescendantPaths(String ancestorPath) {
        return descendantPaths(projectDirs.keySet(), ancestorPath);
    }

    static List<String> childPaths(Collection<String> paths, String parentPath) {
        // the root path is its own parent by construction, so exclude it explicitly
        return paths.stream().filter(p -> p.equals(parentPath) == false && parentPath.equals(parentPath(p))).toList();
    }

    static List<String> descendantPaths(Collection<String> paths, String ancestorPath) {
        String prefix = ancestorPath.equals(Project.PATH_SEPARATOR) ? Project.PATH_SEPARATOR : ancestorPath + Project.PATH_SEPARATOR;
        return paths.stream().filter(p -> p.equals(ancestorPath) == false && p.startsWith(prefix)).toList();
    }

    static String parentPath(String path) {
        int idx = path.lastIndexOf(Project.PATH_SEPARATOR);
        return idx <= 0 ? Project.PATH_SEPARATOR : path.substring(0, idx);
    }

    /** Parameters used to seed this service once at registration time. */
    public interface Params extends BuildServiceParameters {
        MapProperty<String, File> getProjectDirs();
    }
}
