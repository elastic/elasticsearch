/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal

import org.elasticsearch.gradle.fixtures.AbstractProjectBuilderPluginSpec
import org.gradle.api.Plugin
import org.gradle.api.initialization.ProjectDescriptor

class ProjectDirectoriesSettingsPluginTests extends AbstractProjectBuilderPluginSpec {

    @Override
    Class<? extends Plugin> getPluginClassUnderTest() {
        return ProjectDirectoriesSettingsPlugin.class
    }

    def "collectProjectDirs maps the descriptor tree to normalized project directories"() {
        given:
        File rootDir = new File("/tmp/root")
        ProjectDescriptor leaf = projectDescriptor(":modules:a", new File(rootDir, "modules/a/./"), [] as Set<ProjectDescriptor>)
        ProjectDescriptor modules = projectDescriptor(":modules", new File(rootDir, "modules"), [leaf] as Set<ProjectDescriptor>)
        ProjectDescriptor root = projectDescriptor(":", rootDir, [modules] as Set<ProjectDescriptor>)

        when:
        Map<String, File> dirs = ProjectDirectoriesSettingsPlugin.collectProjectDirs(root)

        then:
        dirs == [":": rootDir, ":modules": new File(rootDir, "modules"), ":modules:a": new File(rootDir, "modules/a")]
    }

    def "buildDirs maps conventional build directories to project paths"() {
        expect:
        ProjectDirectoriesService.buildDirs([":": new File("/r"), ":a": new File("/r/a")]) ==
            [(new File("/r/build")): ":", (new File("/r/a/build")): ":a"]
    }

    def "parentPath resolves the parent project path"() {
        expect:
        ProjectDirectoriesService.parentPath(path) == parent

        where:
        path          | parent
        ":modules"    | ":"
        ":modules:a"  | ":modules"
        ":a:b:c"      | ":a:b"
    }

    def "child and descendant queries"() {
        given:
        def paths = [":", ":modules", ":modules:a", ":modules:a:qa", ":modules:b", ":plugins", ":modulesx"]

        expect:
        ProjectDirectoriesService.childPaths(paths, ":modules") == [":modules:a", ":modules:b"]
        ProjectDirectoriesService.descendantPaths(paths, ":modules") == [":modules:a", ":modules:a:qa", ":modules:b"]
        ProjectDirectoriesService.childPaths(paths, ":") == [":modules", ":plugins", ":modulesx"]
        ProjectDirectoriesService.descendantPaths(paths, ":") == paths - ":"
    }

    private static ProjectDescriptor projectDescriptor(String path, File projectDir, Set<ProjectDescriptor> children) {
        // ProjectDescriptor instances are created by Gradle during settings initialization and
        // cannot be directly instantiated in unit tests, so this small interface-backed test
        // double only implements the methods the mapping helper reads.
        return [
            getPath: { -> path },
            getProjectDir: { -> projectDir },
            getChildren: { -> children },
        ] as ProjectDescriptor
    }
}
